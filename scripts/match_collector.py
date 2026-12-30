"""craneの対戦CIから、TIGERs戦の結果を集める。

出力:
  match_data.json               全試合の要約と、A/B実験の集計
  match-timelines/<run_id>.json 試合の流れ（画面では、試合を開いたときだけ読む）
"""

from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import argparse
import gzip
import json
import math
import pathlib
import re
import shutil
import statistics

import github_api

REPO = "ibis-ssl/crane"
# (ワークフロー, 絞り込み)
MATCH_WORKFLOWS = (
    # 2026-12-27 に match-vs-tigers.yaml から match.yaml へ移った
    ("match-vs-tigers.yaml", None),
    ("match.yaml", None),
    # develop へのマージごとの対戦は、ここから呼ばれるので、この run に成果物が付く
    ("docker_build.yaml", {"branch": "develop", "event": "push"}),
)
SUMMARY_ARTIFACT = "match-summary"
CACHE_DIR = pathlib.Path("cache")
TIMELINE_DIR = "match-timelines"
SCHEMA_VERSION = 2
LOOKBACK_DAYS = 90

# crane #1666 のマージ時刻。これより前は、TIGERs 側が crane の機体へも指令を送っていた
VALID_SINCE = "2026-12-25T08:54:20Z"

# 試合の進行を表すだけのイベント（crane の summarize_matches.py と同じ。得点は goals に持つ）
PROGRESS_EVENTS = {"GOAL", "POSSIBLE_GOAL", "INVALID_GOAL", "PLACEMENT_SUCCEEDED"}
# 流れを見るときに要らないもの
TIMELINE_EXCLUDED = {"POSSIBLE_GOAL", "PLACEMENT_SUCCEEDED"}

SHORT_MATCH_MINUTES = 5
DEFAULT_ROBOT_MODEL = "orion"
OVERRIDE_KEYS = ("crane_launch_args", "cm4_sim_args", "cm4_sim_tag", "simulator_cli_tag")


# ---------------------------------------------------------------- 旧CI（テキスト）


def parse_match_result(text: str) -> dict | None:
    """旧CIの match_result.txt を読む。"""
    duration = re.search(r"試合時間: ([\d.]+)秒", text)
    score = re.search(r"最終スコア: ibis (\d+) - (\d+) TIGERs Mannheim", text)
    if not duration or not score:
        return None

    def parse_team(section: re.Match | None) -> dict:
        body = section.group(1) if section else ""
        cards = re.search(r"イエローカード: (\d+)枚", body)
        return {
            "yellow_cards": int(cards.group(1)) if cards else 0,
            "breakdown": {k: int(v) for k, v in re.findall(r"(\w+): (\d+)回", body)},
        }

    return {
        # 途中から付いた行。未完了でも run は成功になる。行がない頃の結果は、完了とみなす
        "completed": "試合の完了: 未完了" not in text,
        "duration_sec": float(duration.group(1)),
        "score_ibis": int(score.group(1)),
        "score_tigers": int(score.group(2)),
        "fouls": {
            "ibis": parse_team(
                re.search(r"YELLOW \(ibis\):(.*?)(?=BLUE \(TIGERs|\Z)", text, re.DOTALL)
            ),
            "tigers": parse_team(
                re.search(r"BLUE \(TIGERs Mannheim\):(.*?)(?===|\Z)", text, re.DOTALL)
            ),
        },
    }


def convert_legacy(record: dict) -> dict:
    """旧CIの1試合（schema_version がなかった頃の match_data.json も同じ形）を今の形にする。"""

    def team(name: str) -> dict:
        fouls = record.get("fouls", {}).get(name) or {}
        return {
            "yellow_cards": fouls.get("yellow_cards", 0),
            "events": foul_events(fouls.get("breakdown", {})),
        }

    # 手動起動では別の版のイメージを指定でき、どれを使ったかが結果に残っていない
    is_version_known = record.get("event") in ("push", "schedule")
    date = record["date"]
    if "/" in date:
        date = to_iso(datetime.strptime(date, "%Y/%m/%d %H:%M:%S"))
    return {
        "run_id": record["run_id"],
        "match_id": "",
        "date": date,
        "sha": record.get("head_sha", "")[:7] if is_version_known else "",
        "branch": record.get("branch", ""),
        "condition": "" if is_version_known else f"{record.get('branch', '')}（手動起動）",
        "minutes": None,
        "duration_sec": record["duration_sec"],
        "score_ibis": record["score_ibis"],
        "score_tigers": record["score_tigers"],
        "goals": None,
        "ibis": team("ibis"),
        "tigers": team("tigers"),
        "is_develop": is_version_known and record.get("branch") == "develop",
        # 予定の試合時間が残っていないので、実時間で見分ける
        "is_short": record["duration_sec"] < SHORT_MATCH_MINUTES * 60,
        "has_timeline": False,
        "is_mixed_environment": False,
    }


# ---------------------------------------------------------------- 新CI（match-summary）


def is_valid(entry: dict) -> bool:
    """crane の summarize_matches.py と同じ基準で、使える試合かを決める。"""
    result = entry.get("result")
    return bool(result and result["completed"] and not entry["meta"].get("stopped"))


def sha_of(condition: dict) -> str:
    """戦った版。イメージを直接指定した試合では sha が空なので、タグから読む。"""
    tag = re.fullmatch(r"(?:match|scenario)-([0-9a-f]{40})", condition["crane_tag"])
    return condition["sha"] or (tag.group(1) if tag else "")


def is_mixed_environment(entries: list) -> bool:
    """対戦環境が試合によって違うか（crane の summarize_matches.py と同じ基準）。"""
    harnesses = {e["meta"]["harness"] for e in entries if "harness" in e["meta"]}
    digests = defaultdict(set)
    for entry in entries:
        for image, digest in entry["meta"].get("images", {}).items():
            if "ssl-log-recorder" not in image:  # 記録するだけで、試合には影響しない
                digests[image].add(digest)
    return len(harnesses) > 1 or any(len(d) > 1 for d in digests.values())


def is_plain_develop(condition: dict, branch: str, is_on_develop) -> bool:
    """設定を変えていない develop の版か。

    比較対象 (key b) は、変更側のブランチから起動されるので、ブランチ名では決められない。
    """
    if condition["key"] != "b" and branch != "develop":
        return False
    if any(condition.get(k) for k in OVERRIDE_KEYS):
        return False
    if condition.get("robot_model", DEFAULT_ROBOT_MODEL) != DEFAULT_ROBOT_MODEL:
        return False
    sha = sha_of(condition)
    return bool(sha) and is_on_develop(sha)


def parse_summary(entries: list, run: dict, is_on_develop) -> tuple[list, dict]:
    """summary.json から、TIGERs戦の (試合の一覧, 試合ID -> 試合の流れ) を作る。"""
    matches, timelines = [], {}
    mixed = is_mixed_environment(entries)
    for entry in entries:
        meta, result = entry["meta"], entry.get("result")
        condition = meta["condition"]
        # 相手を選べるようになる前の結果は、すべて TIGERs との対戦
        if condition.get("opponent", "tigers") != "tigers" or not is_valid(entry):
            continue
        timeline = result.get("timeline", [])
        goals = [[e["t"], e["team"]] for e in timeline if e["event"] == "GOAL"]
        ours, theirs = result["ours"], result["theirs"]
        matches.append(
            {
                "run_id": run["id"],
                "match_id": meta["id"],
                "date": to_iso(run["created_at"]),
                "sha": sha_of(condition)[:7],
                "branch": run.get("head_branch") or "",
                "condition": condition["name"],
                "minutes": meta["minutes"],
                "duration_sec": result["duration_sec"],
                "score_ibis": ours["score"],
                "score_tigers": theirs["score"],
                # 記録が得点と合わないときは、時刻を使わせない
                "goals": goals if len(goals) == ours["score"] + theirs["score"] else None,
                "ibis": {
                    "yellow_cards": ours["yellow_cards"],
                    "events": foul_events(ours["events"]),
                },
                "tigers": {
                    "yellow_cards": theirs["yellow_cards"],
                    "events": foul_events(theirs["events"]),
                },
                "is_develop": is_plain_develop(
                    condition, run.get("head_branch") or "", is_on_develop
                ),
                "is_short": meta["minutes"] < SHORT_MATCH_MINUTES,
                "has_timeline": bool(timeline),
                "is_mixed_environment": mixed,
            }
        )
        if timeline:
            timelines[meta["id"]] = [
                [e["t"], e["team"], e["event"]]
                for e in timeline
                if e["event"] not in TIMELINE_EXCLUDED
            ]
    return matches, timelines


# ---------------------------------------------------------------- 集計


def foul_events(events: dict) -> dict:
    return {k: v for k, v in events.items() if k not in PROGRESS_EVENTS}


def to_iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def outcome(match: dict) -> str:
    """勝敗は、CIごとに表記が違う文字列ではなくスコアから決める。"""
    diff = match["score_ibis"] - match["score_tigers"]
    return "win" if diff > 0 else "loss" if diff < 0 else "draw"


def record_of(matches: list) -> dict:
    outcomes = [outcome(m) for m in matches]
    return {
        "total": len(matches),
        "wins": outcomes.count("win"),
        "draws": outcomes.count("draw"),
        "losses": outcomes.count("loss"),
    }


def welch_difference(values: list, base: list, with_interval: bool = True) -> dict:
    """平均の差と95%区間（crane の summarize_matches.py と同じ計算）。"""
    diff = statistics.fmean(values) - statistics.fmean(base)
    result = {"diff": round(diff, 4), "low": None, "high": None}
    if not with_interval or min(len(values), len(base)) < 2:
        return result
    parts = [statistics.variance(v) / len(v) for v in (values, base)]
    if sum(parts) == 0:
        return result

    from scipy.stats import t

    dof = sum(parts) ** 2 / sum(
        p**2 / (len(v) - 1) for p, v in zip(parts, (values, base))
    )
    half = float(t.ppf(0.975, dof)) * math.sqrt(sum(parts))
    return {**result, "low": round(diff - half, 4), "high": round(diff + half, 4)}


def build_experiments(matches: list) -> list:
    """同じ run で、変更版 (a) と比較対象 (b) を戦わせた組。"""
    runs: dict = defaultdict(lambda: {"a": [], "b": []})
    for m in matches:
        side = m["match_id"].partition("-")[0]
        if side in ("a", "b"):
            runs[m["run_id"]][side].append(m)

    def side_summary(group: list) -> dict:
        return {
            "name": group[0]["condition"],
            "sha": group[0]["sha"],
            **record_of(group),
            "goals_for": round(statistics.fmean(m["score_ibis"] for m in group), 3),
            "goals_against": round(statistics.fmean(m["score_tigers"] for m in group), 3),
        }

    experiments = []
    for run_id, sides in runs.items():
        a, b = sides["a"], sides["b"]
        if not a or not b:
            continue
        mixed = any(m["is_mixed_environment"] for m in a + b)
        experiments.append(
            {
                "run_id": run_id,
                "date": a[0]["date"],
                "branch": a[0]["branch"],
                "minutes": a[0]["minutes"],
                "is_short": a[0]["is_short"],
                "is_mixed_environment": mixed,
                "variant": side_summary(a),
                "baseline": side_summary(b),
                "goal_difference": welch_difference(
                    *([m["score_ibis"] - m["score_tigers"] for m in g] for g in (a, b)),
                    with_interval=not mixed,
                ),
            }
        )
    return sorted(experiments, key=lambda e: (e["date"], e["run_id"]))


def merge_matches(previous: list, updates: dict) -> list:
    """読み直した run は丸ごと置き換え、残りは前回のものを引き継ぐ。"""
    merged = [m for m in previous if m["run_id"] not in updates]
    for matches in updates.values():
        merged.extend(matches)
    merged = [m for m in merged if m["date"] >= VALID_SINCE]
    return sorted(merged, key=lambda m: (m["date"], m["run_id"], m["match_id"]))


# ---------------------------------------------------------------- 取得


def read_json(path: pathlib.Path, default):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def write_json(path: pathlib.Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    path.write_text(text, encoding="utf-8")


def load_previous(path: pathlib.Path) -> tuple[list, bool]:
    """前回の (試合の一覧, 今の形式だったか)。"""
    data = read_json(path, {"matches": []})
    if data.get("schema_version") == SCHEMA_VERSION:
        return data["matches"], True
    return [convert_legacy(m) for m in data["matches"]], False


class Collector:
    def __init__(self, api):
        self.api = api
        self.ancestors_path = CACHE_DIR / "match-develop-shas.json"
        # develop に入った版は外れないので、入っているものだけを覚える
        self.develop_shas = set(read_json(self.ancestors_path, []))

    def is_on_develop(self, sha: str) -> bool:
        if sha not in self.develop_shas:
            if not self.api.is_ancestor(REPO, sha, "develop"):
                return False
            self.develop_shas.add(sha)
        return True

    def download(self, artifact: dict, filename: str) -> str | None:
        """成果物の中の1ファイル。再実行で差し替わると ID が変わるので、ID をキーに残す。"""
        path = CACHE_DIR / f"match-file-{artifact['id']}.gz"
        if path.exists():
            return gzip.decompress(path.read_bytes()).decode("utf-8")
        text = self.api.download_artifact(REPO, artifact["id"]).get(filename)
        if text is not None:
            path.write_bytes(gzip.compress(text.encode("utf-8")))
        return text

    def fetch_run(self, run: dict) -> tuple[list, dict] | None:
        """run の (試合, 流れ)。結果が見つからないときは None（前回のものを残す）。"""
        # 新しい run は成果物が100件を超えるので、名前で探す
        artifacts = self.api.get_run_artifacts(REPO, run["id"], name=SUMMARY_ARTIFACT)
        if artifacts:
            if artifacts[0].get("expired"):
                return None
            text = self.download(artifacts[0], "summary.json")
            if text is None:
                raise RuntimeError("summary.json が見つかりません")
            return parse_summary(json.loads(text), run, self.is_on_develop)

        if run["conclusion"] != "success":
            return None
        artifacts = [
            a
            for a in self.api.get_run_artifacts(REPO, run["id"])
            if a["name"].startswith("match-result-")
        ]
        if not artifacts or artifacts[0].get("expired"):
            return None
        text = self.download(artifacts[0], "match_result.txt")
        parsed = parse_match_result(text) if text else None
        if parsed is None:
            raise RuntimeError("match_result.txt を読めません")
        if not parsed["completed"]:
            return [], {}
        record = {
            "run_id": run["id"],
            "date": to_iso(run["created_at"]),
            "head_sha": run.get("head_sha") or "",
            "branch": run.get("head_branch") or "",
            "event": run["event"],
            **parsed,
        }
        return [convert_legacy(record)], {}

    def save(self) -> None:
        write_json(self.ancestors_path, sorted(self.develop_shas))


def collect(api, incremental: bool) -> dict:
    CACHE_DIR.mkdir(exist_ok=True)
    previous, is_current = load_previous(CACHE_DIR / "match_data.json")
    # run ID -> 読んだときの更新時刻。失敗したジョブを再実行すると更新時刻が変わる
    seen_path = CACHE_DIR / "match-runs.json"
    seen = read_json(seen_path, {}) if incremental and is_current else {}

    since = max(
        datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=LOOKBACK_DAYS),
        datetime.strptime(VALID_SINCE, "%Y-%m-%dT%H:%M:%SZ"),
    )
    runs = [
        run
        for workflow, filters in MATCH_WORKFLOWS
        for run in api.get_workflow_duration_list(
            REPO, workflow, cutoff_date=since, filters=filters
        )
        if run["created_at"] >= since
    ]
    targets = [r for r in runs if seen.get(str(r["id"])) != to_iso(r["updated_at"])]
    print(f"対象 {len(runs)} run のうち {len(targets)} run を読みます")

    collector = Collector(api)

    def fetch(run: dict):
        try:
            return run, collector.fetch_run(run), None
        except Exception as e:  # 1つの失敗で全体を止めない。次回また読む
            return run, None, e

    updates, failures = {}, 0
    with ThreadPoolExecutor(max_workers=10) as executor:
        for run, fetched, error in executor.map(fetch, targets):
            if error:
                failures += 1
                print(f"run_id={run['id']}: 取得失敗: {error}")
                continue
            seen[str(run["id"])] = to_iso(run["updated_at"])
            if fetched is None:
                continue
            matches, timelines = fetched
            updates[run["id"]] = matches
            path = CACHE_DIR / TIMELINE_DIR / f"{run['id']}.json"
            if timelines:
                write_json(path, timelines)
            else:
                path.unlink(missing_ok=True)

    collector.save()
    write_json(seen_path, seen)
    matches = merge_matches(previous, updates)
    if failures:
        # このジョブが失敗すると、ほかのページも公開されない。出せるデータがあれば続ける
        if not matches:
            raise RuntimeError("どの run も読めず、前回のデータもありません")
        print(f"::warning::{failures} run を読めませんでした。次回また読みます")
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": to_iso(datetime.now(timezone.utc)),
        "valid_since": VALID_SINCE,
        "matches": matches,
        "experiments": build_experiments(matches),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--github_token", required=True)
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="前回から変わっていない run を読み飛ばす",
    )
    args = parser.parse_args()

    data = collect(github_api.GitHubWorkflowAPI(args.github_token), args.incremental)
    write_json(pathlib.Path("match_data.json"), data)
    output = pathlib.Path(TIMELINE_DIR)
    output.mkdir(exist_ok=True)
    cached = CACHE_DIR / TIMELINE_DIR
    if cached.exists():
        shutil.copytree(cached, output, dirs_exist_ok=True)

    record = record_of(data["matches"])
    print(
        f"完了: {record['total']} 試合（{record['wins']}勝 {record['draws']}分 "
        f"{record['losses']}敗）、A/B実験 {len(data['experiments'])} 件"
    )


if __name__ == "__main__":
    main()
