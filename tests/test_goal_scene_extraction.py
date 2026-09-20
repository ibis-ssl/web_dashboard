import gzip
import math
import pathlib
import struct
import sys
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, str(REPO_ROOT / "scripts" / "proto"))

import ssl_log_parser
from state import ssl_gc_referee_message_pb2
from state import ssl_gc_game_event_pb2
from messages_robocup_ssl_wrapper_tracked_pb2 import TrackerWrapperPacket
from messages_robocup_ssl_detection_tracked_pb2 import TeamColor


def _set_team(team, name, score):
    team.name = name
    team.score = score
    team.red_cards = 0
    team.yellow_cards = 0
    team.timeouts = 0
    team.timeout_time = 0
    team.goalkeeper = 0


def _referee(yellow_score, blue_score, stage=1, command=1, counter=1, game_events=None):
    ref = ssl_gc_referee_message_pb2.Referee()
    ref.packet_timestamp = counter
    ref.stage = stage
    ref.command = command
    ref.command_counter = counter
    ref.command_timestamp = counter
    _set_team(ref.yellow, "YellowTeam", yellow_score)
    _set_team(ref.blue, "BlueTeam", blue_score)
    if game_events:
        for ge in game_events:
            ref.game_events.append(ge)
    return ref


def _tracker(frame_num, t_sec, ball_x=1.0, ball_y=0.0):
    w = TrackerWrapperPacket()
    w.uuid = "test-uuid"
    tf = w.tracked_frame
    tf.frame_number = frame_num
    tf.timestamp = t_sec
    b = tf.balls.add()
    b.pos.x = ball_x
    b.pos.y = ball_y
    b.pos.z = 0.0
    b.vel.x = 0.0
    b.vel.y = 0.0
    b.vel.z = 0.0
    r = tf.robots.add()
    r.robot_id.id = 0
    r.robot_id.team_color = TeamColor.Value("TEAM_COLOR_YELLOW")
    r.pos.x = ball_x - 0.5
    r.pos.y = ball_y
    r.orientation = 0.0
    return w


def _build_log(*entries):
    """entries: [(timestamp_ns, msg_type, protobuf_obj), ...]"""
    data = bytearray(ssl_log_parser.SSL_LOG_HEADER)
    data.extend(struct.pack(">i", 1))
    for timestamp_ns, msg_type, obj in entries:
        payload = obj.SerializeToString()
        data.extend(
            struct.pack(
                ">qii",
                timestamp_ns,
                msg_type,
                len(payload),
            )
        )
        data.extend(payload)
    return gzip.compress(bytes(data))


class GoalSceneExtractionTest(unittest.TestCase):
    def test_delayed_score_update_preserves_goal_scene(self):
        """ゴール判定からスコア更新までに20秒遅延があっても、ゴール直前10秒間のシーンが正しく抽出されること。"""
        fps = 30
        duration_total_sec = 40.0
        entries = []

        # 0〜40秒まで 30fps で Tracker フレームを生成
        for fi in range(int(duration_total_sec * fps)):
            t_sec = fi / fps
            t_ns = int(t_sec * 1e9)
            entries.append((t_ns, ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))

        # t=10.0秒に POSSIBLE_GOAL (Yellow) イベント発生
        ge = ssl_gc_game_event_pb2.GameEvent()
        ge.type = ssl_log_parser.POSSIBLE_GOAL_TYPE
        ge.possible_goal.by_team = ssl_log_parser._TEAM_YELLOW

        t_goal_ns = int(10.0 * 1e9)
        entries.append(
            (t_goal_ns, ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1, game_events=[ge]))
        )

        # t=30.0秒にスコアが 1 に更新 (20秒の遅延)
        t_score_ns = int(30.0 * 1e9)
        entries.append(
            (t_score_ns, ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 0, command=1))
        )

        # 時系列順にソート
        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        # ゴールシーン抽出
        scenes = ssl_log_parser.extract_goal_scenes(log_bytes)
        self.assertEqual(len(scenes), 1, "遅延スコア更新時でもゴールシーンが抽出されること")

        scene = scenes[0]
        self.assertEqual(scene["goal_index"], 0)
        self.assertEqual(scene["scored_by"], "yellow")
        self.assertEqual(scene["score_after"], {"yellow": 1, "blue": 0})
        self.assertEqual(scene["duration_sec"], 10.0)
        self.assertEqual(scene["fps"], 10)
        # 10秒 * 10fps = 100フレーム
        self.assertEqual(len(scene["frames"]), 100)

    def test_goal_type_event_extracted(self):
        """GameEvent GOAL (type 8) のみが出力されたログでも正しく抽出されること。"""
        fps = 20
        entries = []
        for fi in range(int(25.0 * fps)):
            t_sec = fi / fps
            entries.append((int(t_sec * 1e9), ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))

        # t=8.0秒に GOAL (type 8, Blue) イベント
        ge = ssl_gc_game_event_pb2.GameEvent()
        ge.type = ssl_log_parser.GOAL_TYPE
        ge.goal.by_team = ssl_log_parser._TEAM_BLUE
        entries.append(
            (int(8.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1, game_events=[ge]))
        )

        # t=15.0秒にスコアが Blue: 1 に更新
        entries.append(
            (int(15.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 1, command=1))
        )

        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        scenes = ssl_log_parser.extract_goal_scenes(log_bytes)
        self.assertEqual(len(scenes), 1)
        self.assertEqual(scenes[0]["scored_by"], "blue")
        self.assertEqual(scenes[0]["score_after"], {"yellow": 0, "blue": 1})

    def test_fallback_to_stop_transition(self):
        """GameEvent が一切ない場合、スコア更新前の最新 STOP 遷移がシーン終了時刻としてフォールバックされること。"""
        fps = 20
        entries = []
        for fi in range(int(30.0 * fps)):
            t_sec = fi / fps
            entries.append((int(t_sec * 1e9), ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))

        # t=0: NORMAL_START (2)
        entries.append((0, ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=2)))

        # t=12.0秒: ゴールが決まり審判が STOP (1) に切り替え (GameEvent なし)
        entries.append((int(12.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1)))

        # t=22.0秒: スコア加算 (Yellow: 1)
        entries.append((int(22.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 0, command=1)))

        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        scenes = ssl_log_parser.extract_goal_scenes(log_bytes)
        self.assertEqual(len(scenes), 1)
        self.assertEqual(scenes[0]["scored_by"], "yellow")

    def test_multiple_goals_independent_scenes(self):
        """複数ゴールがある場合、それぞれのゴールシーンが欠落せず順序正しく抽出されること。"""
        fps = 20
        entries = []
        for fi in range(int(50.0 * fps)):
            t_sec = fi / fps
            entries.append((int(t_sec * 1e9), ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))

        # Goal 1: Yellow (t=10.0s にイベント, t=18.0s にスコア更新)
        ge1 = ssl_gc_game_event_pb2.GameEvent()
        ge1.type = ssl_log_parser.POSSIBLE_GOAL_TYPE
        ge1.possible_goal.by_team = ssl_log_parser._TEAM_YELLOW
        entries.append((int(10.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1, game_events=[ge1])))
        entries.append((int(18.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 0, command=1)))

        # Goal 2: Blue (t=32.0s にイベント, t=40.0s にスコア更新)
        ge2 = ssl_gc_game_event_pb2.GameEvent()
        ge2.type = ssl_log_parser.POSSIBLE_GOAL_TYPE
        ge2.possible_goal.by_team = ssl_log_parser._TEAM_BLUE
        entries.append((int(32.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 0, command=1, game_events=[ge2])))
        entries.append((int(40.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 1, command=1)))

        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        scenes = ssl_log_parser.extract_goal_scenes(log_bytes)
        self.assertEqual(len(scenes), 2)
        self.assertEqual(scenes[0]["goal_index"], 0)
        self.assertEqual(scenes[0]["scored_by"], "yellow")
        self.assertEqual(scenes[0]["score_after"], {"yellow": 1, "blue": 0})

        self.assertEqual(scenes[1]["goal_index"], 1)
        self.assertEqual(scenes[1]["scored_by"], "blue")
        self.assertEqual(scenes[1]["score_after"], {"yellow": 1, "blue": 1})

    def test_extract_full_analysis_includes_goal_scenes(self):
        """extract_full_analysis でも遅延スコア更新のゴールシーンが正しく抽出されること。"""
        fps = 20
        entries = []
        for fi in range(int(35.0 * fps)):
            t_sec = fi / fps
            entries.append((int(t_sec * 1e9), ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))

        ge = ssl_gc_game_event_pb2.GameEvent()
        ge.type = ssl_log_parser.POSSIBLE_GOAL_TYPE
        ge.possible_goal.by_team = ssl_log_parser._TEAM_YELLOW
        entries.append((int(10.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1, game_events=[ge])))
        entries.append((int(28.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(1, 0, command=1)))

        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        analysis = ssl_log_parser.extract_full_analysis(log_bytes)
        self.assertIn("goal_scenes", analysis)
        self.assertEqual(len(analysis["goal_scenes"]), 1)
        self.assertEqual(analysis["goal_scenes"][0]["scored_by"], "yellow")
        self.assertEqual(analysis["goal_scenes"][0]["score_after"], {"yellow": 1, "blue": 0})
        self.assertEqual(len(analysis["goal_scenes"][0]["frames"]), 100)

    def test_zero_zero_returns_empty_scenes(self):
        """ゴールが1件もないログでは空リストが返ること。"""
        fps = 20
        entries = []
        for fi in range(int(10.0 * fps)):
            t_sec = fi / fps
            entries.append((int(t_sec * 1e9), ssl_log_parser.MSG_TYPE_TRACKER, _tracker(fi, t_sec)))
        entries.append((0, ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=2)))
        entries.append((int(10.0 * 1e9), ssl_log_parser.MSG_TYPE_REFEREE, _referee(0, 0, command=1)))

        entries.sort(key=lambda x: x[0])
        log_bytes = _build_log(*entries)

        scenes = ssl_log_parser.extract_goal_scenes(log_bytes)
        self.assertEqual(scenes, [])


if __name__ == "__main__":
    unittest.main()
