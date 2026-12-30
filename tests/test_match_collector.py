import pathlib
import sys
import tempfile
import unittest
from datetime import datetime
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import match_collector as mc

LEGACY_TEXT = """=== 対戦試合結果 ===

試合時間: 168.9秒
最終スコア: ibis 0 - 1 TIGERs Mannheim

結果: TIGERs Mannheim WIN

=== ファウル・カード詳細 ===

YELLOW (ibis):
  イエローカード: 2枚
  ファウル内訳:
    BOT_CRASH_UNIQUE: 6回
    PLACEMENT_SUCCEEDED: 3回

BLUE (TIGERs Mannheim):
  イエローカード: 1枚
  ファウル内訳:
    GOAL: 1回
    KEEPER_HELD_BALL: 2回

=== ファウル時系列 ===
"""


def entry(match_id="a-01", ours=0, theirs=0, sha="a" * 40, stopped=(), completed=True,
          minutes=10, **condition):
    events = [("ours", ours), ("theirs", theirs)]
    timeline = [
        {"t": 10.0 * (i + 1), "team": team, "event": "GOAL"}
        for team, count in events
        for i in range(count)
    ]
    timeline.append({"t": 99.0, "team": "ours", "event": "PLACEMENT_SUCCEEDED"})

    def side(score):
        return {
            "score": score,
            "yellow_cards": 1,
            "events": {"GOAL": score, "PLACEMENT_SUCCEEDED": 1, "BOT_CRASH_UNIQUE": 2},
        }

    return {
        "meta": {
            "id": match_id,
            "minutes": minutes,
            "stopped": list(stopped),
            "condition": {
                "key": match_id[0],
                "name": "条件",
                "sha": sha,
                "crane_tag": f"match-{sha}",
                "robot_model": "orion",
                "opponent": "tigers",
                **condition,
            },
        },
        "result": {
            "completed": completed,
            "duration_sec": 900.0,
            "ours": side(ours),
            "theirs": side(theirs),
            "timeline": timeline,
        },
    }


def run(run_id=1, branch="feat/x", conclusion="success", updated=(2026, 12, 28, 1)):
    return {
        "id": run_id,
        "created_at": datetime(2026, 12, 28),
        "updated_at": datetime(*updated),
        "head_branch": branch,
        "head_sha": "c" * 40,
        "conclusion": conclusion,
        "event": "workflow_dispatch",
    }


def parse(entries, branch="feat/x", on_develop=True):
    return mc.parse_summary(entries, run(branch=branch), lambda sha: on_develop)


class LegacyTest(unittest.TestCase):
    def convert(self, **extra):
        parsed = mc.parse_match_result(LEGACY_TEXT)
        return mc.convert_legacy(
            {"run_id": 1, "date": "2026/12/27 12:59:19", "branch": "develop",
             "head_sha": "c" * 40, "event": "push", **parsed, **extra}
        )

    def test_result_comes_from_score_not_label(self):
        self.assertEqual(mc.outcome(self.convert()), "loss")

    def test_progress_events_are_not_fouls(self):
        match = self.convert()
        self.assertEqual(match["ibis"], {"yellow_cards": 2, "events": {"BOT_CRASH_UNIQUE": 6}})
        self.assertEqual(match["tigers"], {"yellow_cards": 1, "events": {"KEEPER_HELD_BALL": 2}})

    def test_date_and_flags(self):
        match = self.convert()
        self.assertEqual(match["date"], "2026-12-27T12:59:19Z")
        self.assertTrue(match["is_develop"])
        self.assertTrue(match["is_short"])
        self.assertFalse(self.convert(duration_sec=420.0)["is_short"])

    def test_manual_run_does_not_claim_a_version(self):
        for event in ("workflow_dispatch", None):  # None は、event を持たない前回のデータ
            match = self.convert(event=event)
            self.assertFalse(match["is_develop"])
            self.assertEqual(match["sha"], "")

    def test_completion_line(self):
        self.assertTrue(mc.parse_match_result(LEGACY_TEXT)["completed"])
        for line, completed in (("完了", True), ("未完了（NORMAL_FIRST_HALF、残り55秒）", False)):
            text = LEGACY_TEXT + f"試合の完了: {line}\n"
            self.assertEqual(mc.parse_match_result(text)["completed"], completed)

    def test_unreadable_text(self):
        self.assertIsNone(mc.parse_match_result("結果なし"))


class SummaryTest(unittest.TestCase):
    def test_goals_and_timeline(self):
        matches, timelines = parse([entry(ours=1, theirs=2)])
        self.assertEqual(matches[0]["goals"], [[10.0, "ours"], [10.0, "theirs"], [20.0, "theirs"]])
        self.assertEqual({e[2] for e in timelines["a-01"]}, {"GOAL"})
        self.assertEqual(matches[0]["ibis"]["events"], {"BOT_CRASH_UNIQUE": 2})

    def test_goal_times_dropped_when_they_disagree_with_score(self):
        broken = entry(ours=1)
        broken["result"]["ours"]["score"] = 2
        self.assertIsNone(parse([broken])[0][0]["goals"])

    def test_skips_invalid_and_other_opponents(self):
        no_result = {**entry("a-05"), "result": None}
        entries = [
            entry("a-01"),
            entry("a-02", stopped=["cm4-sim"]),
            entry("a-03", completed=False),
            entry("a-04", opponent="erforce"),
            no_result,
        ]
        matches, timelines = parse(entries)
        self.assertEqual([m["match_id"] for m in matches], ["a-01"])
        self.assertEqual(list(timelines), ["a-01"])

    def test_missing_opponent_means_tigers(self):
        old = entry()
        del old["meta"]["condition"]["opponent"]
        self.assertEqual(len(parse([old])[0]), 1)

    def test_is_develop(self):
        def flag(e, **kwargs):
            return parse([e], **kwargs)[0][0]["is_develop"]

        self.assertTrue(flag(entry("b-01")))
        self.assertTrue(flag(entry("a-01"), branch="develop"))
        self.assertFalse(flag(entry("a-01")))
        self.assertFalse(flag(entry("b-01"), on_develop=False))
        self.assertFalse(flag(entry("b-01", crane_launch_args="x:=1")))
        self.assertFalse(flag(entry("b-01", robot_model="legacy")))
        self.assertFalse(flag(entry("b-01", sha="", crane_tag="custom")))

    def test_version_from_image_tag(self):
        e = entry("a-1", sha="", crane_tag="scenario-" + "d" * 40)
        match = parse([e], branch="develop")[0][0]
        self.assertEqual((match["sha"], match["is_develop"]), ("d" * 7, True))
        self.assertFalse(parse([e], branch="develop", on_develop=False)[0][0]["is_develop"])


class AggregateTest(unittest.TestCase):
    def test_merge_replaces_rerun_and_applies_boundary(self):
        def match(run_id, match_id, date="2026-12-28T00:00:00Z"):
            return {"run_id": run_id, "match_id": match_id, "date": date}

        previous = [
            match(1, "a-01"),
            match(2, "a-01"),
            match(3, "", "2026-12-25T08:54:19Z"),
            match(4, "", "2026-12-25T08:54:20Z"),
        ]
        merged = mc.merge_matches(previous, {1: [match(1, "a-01"), match(1, "a-02")]})
        self.assertEqual(
            [(m["run_id"], m["match_id"]) for m in merged],
            [(4, ""), (1, "a-01"), (1, "a-02"), (2, "a-01")],
        )

    def test_experiments_need_both_sides(self):
        both = parse([entry("a-01", ours=2), entry("a-02"), entry("b-01", theirs=1), entry("b-02")])[0]
        experiment = mc.build_experiments(both)[0]
        self.assertEqual(experiment["variant"]["wins"], 1)
        self.assertEqual(experiment["baseline"]["losses"], 1)
        self.assertEqual(experiment["goal_difference"]["diff"], 1.5)
        self.assertEqual(mc.build_experiments(parse([entry("a-01")])[0]), [])

    def test_no_interval_when_environment_changed(self):
        def experiment(image, digests):
            entries = [entry("a-01", ours=2), entry("a-02"), entry("b-01"), entry("b-02", ours=1)]
            for e, digest in zip(entries, digests):
                e["meta"]["images"] = {image: digest}
            return mc.build_experiments(parse(entries)[0])[0]

        mixed = experiment("ssl-game-controller:latest", "xxxy")
        self.assertTrue(mixed["is_mixed_environment"])
        self.assertIsNone(mixed["goal_difference"]["low"])
        for same in (experiment("ssl-game-controller:latest", "xxxx"), experiment("ssl-log-recorder:latest", "xxxy")):
            self.assertFalse(same["is_mixed_environment"])
            self.assertIsNotNone(same["goal_difference"]["low"])

    def test_welch_known_value(self):
        # 等分散・同数なら、自由度8の普通の t 区間 (t=2.306, 標準誤差=1) になる
        result = mc.welch_difference([1, 2, 3, 4, 5], [2, 3, 4, 5, 6])
        self.assertEqual(result, {"diff": -1.0, "low": -3.306, "high": 1.306})

    def test_welch_without_interval(self):
        self.assertEqual(mc.welch_difference([1], [0, 0]), {"diff": 1, "low": None, "high": None})
        self.assertEqual(mc.welch_difference([1, 1], [0, 0])["low"], None)


class FakeApi:
    def __init__(self, runs, summary):
        self.runs, self.summary = runs, summary
        self.expired, self.artifact_id, self.fail = False, 10, False
        self.missing = False

    def get_workflow_duration_list(self, repo, workflow, cutoff_date=None, filters=None):
        return self.runs if workflow == "match.yaml" else []

    def get_run_artifacts(self, repo, run_id, name=None):
        if self.fail:
            raise RuntimeError("API")
        if self.missing:
            return []
        return [{"id": self.artifact_id, "name": mc.SUMMARY_ARTIFACT, "expired": self.expired}]

    def download_artifact(self, repo, artifact_id):
        return {"summary.json": mc.json.dumps(self.summary)}

    def is_ancestor(self, repo, sha, branch):
        return True


class CollectTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        cache = mock.patch.object(mc, "CACHE_DIR", pathlib.Path(directory.name))
        cache.start()
        self.addCleanup(cache.stop)
        clock = mock.patch.object(mc, "LOOKBACK_DAYS", 100000)
        clock.start()
        self.addCleanup(clock.stop)

    def collect(self, api, incremental=True):
        data = mc.collect(api, incremental)
        mc.write_json(mc.CACHE_DIR / "match_data.json", data)
        return [m["match_id"] for m in data["matches"]]

    def test_rerun_adds_matches_once(self):
        api = FakeApi([run()], [entry("a-01")])
        self.assertEqual(self.collect(api), ["a-01"])
        api.summary, api.artifact_id = [entry("a-01"), entry("a-02")], 11
        self.assertEqual(self.collect(api), ["a-01"])  # 更新時刻が同じなら読まない
        api.runs = [run(updated=(2026, 12, 29))]
        self.assertEqual(self.collect(api), ["a-01", "a-02"])
        self.assertEqual(self.collect(api), ["a-01", "a-02"])

    def test_history_survives_expiry_and_full_mode(self):
        api = FakeApi([run()], [entry("a-01")])
        self.collect(api)
        api.expired = True
        self.assertEqual(self.collect(api, incremental=False), ["a-01"])
        api.missing = True
        for conclusion in ("success", "failure"):
            api.runs = [run(conclusion=conclusion)]
            self.assertEqual(self.collect(api, incremental=False), ["a-01"])
        api.runs = []
        self.assertEqual(self.collect(api, incremental=False), ["a-01"])

    def test_failure_keeps_previous_data_and_retries(self):
        api = FakeApi([run()], [entry("a-01")])
        self.collect(api)
        api.runs.append(run(2))
        api.fail = True
        self.assertEqual(self.collect(api), ["a-01"])
        api.fail = False
        self.assertEqual(self.collect(api), ["a-01", "a-01"])

    def test_total_failure_without_previous_data_is_an_error(self):
        api = FakeApi([run()], [entry("a-01")])
        api.fail = True
        with self.assertRaises(RuntimeError):
            self.collect(api)


if __name__ == "__main__":
    unittest.main()
