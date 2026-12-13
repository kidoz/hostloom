"""Contract checks for the serial worker monitor trace and replay."""

import json
import unittest
from copy import deepcopy
from pathlib import Path

from replay import Record, replay, summarize, unique


class MonitorTraceTests(unittest.TestCase):
    """Compare replay results with the two independently recorded monitor runs."""

    @staticmethod
    def trace(delay_ms: int) -> Record:
        path = Path(__file__).with_name(f"monitor-{delay_ms}ms.json")
        return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)

    def test_replay_matches_registry_and_notification_calls(self) -> None:
        for delay in (50, 2):
            with self.subTest(first_send_ms=delay):
                trace = self.trace(delay)
                recorded = trace["monitors"][0]["polls"]
                polls = replay(trace)["monitors"]["t1"]["polls"]
                self.assertEqual(len(polls), 4)
                calls = []
                for source, poll in zip(recorded, polls, strict=True):
                    self.assertEqual(poll["duration_us"], source["end_us"])
                    for obs, row in zip(source["observations"], poll["observations"], strict=True):
                        self.assertEqual(row["worker"], obs["worker"])
                        self.assertEqual(row["observed_us"], obs["at_us"])
                        if "send" not in obs:
                            self.assertEqual(row["outcome"], "unchanged")
                            self.assertNotIn("poll_to_finish_us", row)
                            continue
                        send = obs["send"]
                        calls.append((row["worker"], row["outcome"]))
                        self.assertEqual(row["poll_to_finish_us"], send["finish_us"])
                        self.assertEqual(
                            row["observation_to_finish_us"], send["finish_us"] - obs["at_us"]
                        )
                self.assertEqual(
                    calls,
                    [
                        ("w1", "sent"),
                        ("w2", "sent"),
                        ("w3", "sent"),
                        ("w2", "failed"),
                        ("w4", "sent"),
                        ("w3", "sent"),
                    ],
                )
                self.assertEqual(
                    [p["removed"] for p in polls], [[], ["w3"], ["w1"], ["w2", "w3", "w4"]]
                )
                self.assertEqual(polls[2]["observations"][0]["outcome"], "unchanged")

    def test_shortening_first_send_predicts_independent_run(self) -> None:
        slow = self.trace(50)
        fast = self.trace(2)
        for trace, expected in ((slow, 55000), (fast, 7000)):
            second = trace["monitors"][0]["polls"][0]["observations"][1]
            self.assertEqual(second["send"]["finish_us"], expected)
            self.assertEqual(expected - second["at_us"], 2000)
        self.assertEqual(replay(slow, cap=2000)["monitors"], replay(fast)["monitors"])


class ReplayTests(unittest.TestCase):
    def setUp(self) -> None:
        self.trace: Record = json.loads(
            Path(__file__).with_name("synthetic.json").read_text(encoding="utf-8"),
            object_pairs_hook=unique,
        )
        self.monitor = self.trace["monitors"][0]
        self.polls = self.monitor["polls"]
        self.first = self.polls[0]["observations"]

    def run_monitor(self, cap: int | None = None) -> Record:
        return replay(self.trace, cap)["monitors"]["t1"]

    def test_slow_send_delays_later_observation(self) -> None:
        for cap, delay in ((None, 50000), (2000, 2000), (60000, 50000), (0, 0)):
            with self.subTest(cap=cap):
                poll = self.run_monitor(cap)["polls"][0]
                second = poll["observations"][1]
                self.assertEqual(second["prior_send_us"], delay)
                self.assertEqual(second["observed_us"], delay + 3000)
                self.assertEqual(second["poll_to_finish_us"], delay + 5000)
                self.assertEqual(second["observation_to_finish_us"], 2000)
                self.assertEqual(second["source_to_finish_us"], delay + 15000)
                self.assertEqual(poll["scan_work_us"], 4000)
                self.assertEqual(poll["duration_us"], delay + 8000)

    def test_failed_send_suppressed_and_removal_allows_reappearance(self) -> None:
        result = self.run_monitor()
        first, second, third = result["polls"]
        self.assertEqual(first["observations"][2]["outcome"], "unchanged")
        self.assertEqual(second["removed"], ["w3"])
        failed = second["observations"][1]
        self.assertEqual(failed["outcome"], "failed")
        self.assertEqual(failed["observation_to_finish_us"], 2500)
        self.assertEqual([o["outcome"] for o in third["observations"]], ["unchanged", "sent"])
        position = result["by_position"]["2"]
        self.assertEqual(position["counts"], {"sent": 2, "failed": 1})
        self.assertEqual(position["poll_to_finish_us"], {"samples": 2, "p99": 55000})
        self.assertEqual(position["source_to_finish_us"], {"samples": 1, "p99": 65000})
        self.assertEqual(position["observation_to_finish_us"]["p99"], 2000)

    def test_nearest_rank_per_success(self) -> None:
        rows = [{"outcome": "sent", "poll_to_finish_us": i} for i in range(100, 0, -1)]
        self.assertEqual(summarize(rows)["poll_to_finish_us"]["p99"], 99)

    def test_failed_first_send_still_delays_next_worker(self) -> None:
        self.first[0]["send"]["outcome"] = "failed"
        first, second, third = self.run_monitor()["polls"][0]["observations"]
        self.assertEqual(first["outcome"], "failed")
        self.assertEqual(second["prior_send_us"], 50000)
        self.assertEqual(third["prior_send_us"], 52000)

    def test_cap_cannot_move_observation_before_its_source(self) -> None:
        self.first[1]["source_us"] = 1020000
        with self.assertRaisesRegex(ValueError, "precedes source"):
            self.run_monitor(2000)

    def test_tenants_have_separate_snapshots_and_settings(self) -> None:
        other = deepcopy(self.monitor)
        other.update(tenant="t2", enabled=False)
        for poll in other["polls"]:
            for obs in poll["observations"]:
                obs.pop("send", None)
        self.trace["monitors"].append(other)
        monitors = replay(self.trace)["monitors"]
        self.assertEqual(monitors["t1"]["by_position"]["1"]["counts"]["sent"], 1)
        self.assertEqual(
            monitors["t2"]["by_position"]["1"], {"counts": {"disabled": 1, "unchanged": 2}}
        )

    def test_empty_scan_removes_every_remaining_worker(self) -> None:
        self.polls[-1].update(observations=[], removed=["w1", "w2"])
        self.assertEqual(self.run_monitor()["polls"][-1]["removed"], ["w1", "w2"])

    def test_capture_requires_selection_and_preserves_recorded_timing(self) -> None:
        self.trace["kind"] = "capture"
        with self.assertRaises(ValueError):
            replay(self.trace)
        self.trace["selection"] = "most_changes"
        self.assertEqual(self.run_monitor()["polls"][0]["duration_us"], 58000)
        with self.assertRaises(ValueError):
            replay(self.trace, 2000)

    def test_reject_inconsistent_traces(self) -> None:
        for target, key, value in (
            (self.trace, "version", True),
            (self.monitor, "tenant", "raw-name"),
            (self.monitor, "interval_us", 0),
            (self.monitor, "enabled", 1),
            (self.polls[0], "cleanup_us", -1),
            (self.polls[0], "end_us", 56000),
            (self.polls[0], "scan_end_us", 54000),
            (self.polls[1], "start_us", 1057999),
            (self.polls[1], "removed", []),
            (self.first[0], "at_us", 999),
            (self.first[0], "changed", False),
            (self.first[0], "snapshot", "raw-value"),
            (self.first[0]["send"], "finish_us", 1999),
            (self.first[0]["send"], "outcome", "unknown"),
            (self.first[1], "worker", "w1"),
            (self.first[1], "at_us", 51999),
            (self.first[1], "source_us", 1053001),
            (self.first[2], "send", self.first[0]["send"]),
            (self.first[2], "payload", {}),
        ):
            with self.subTest(key=key, value=value):
                original = target.copy()
                target[key] = value
                with self.assertRaises(ValueError):
                    replay(self.trace)
                target.clear()
                target.update(original)

    def test_reject_missing_send(self) -> None:
        del self.first[1]["send"]
        with self.assertRaises(ValueError):
            replay(self.trace)

    def test_reject_duplicate_json_fields(self) -> None:
        with self.assertRaises(ValueError):
            json.loads('{"worker":"w1", "worker":"w2"}', object_pairs_hook=unique)


if __name__ == "__main__":
    unittest.main()
