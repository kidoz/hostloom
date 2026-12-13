"""Contract checks for the serial worker monitor trace and replay."""

import json
import unittest
from copy import deepcopy
from pathlib import Path

from check_recordings import normalize_reference, read_trace
from replay import Record, replay, summarize, unique


class RecorderTests(unittest.TestCase):
    def test_export_preserves_failure_suppression_and_reappearance(self) -> None:
        trace = read_trace(Path(__file__).with_name("recorded-example.json"))
        monitor = replay(trace)["monitors"]["t1"]
        self.assertEqual(monitor["interval_us"], 5_000_000)
        polls = monitor["polls"]
        self.assertEqual([p["removed"] for p in polls], [[], [], ["w2"], ["w1"]])
        self.assertEqual(
            [
                (r["worker"], r["snapshot"], r["outcome"])
                for poll in polls
                for r in poll["observations"]
            ],
            [
                ("w1", "s1", "sent"),
                ("w1", "s2", "failed"),
                ("w2", "s1", "sent"),
                ("w1", "s2", "unchanged"),
                ("w2", "s1", "sent"),
            ],
        )

    def test_reference_aliases_follow_observations_without_inventing_source_times(self) -> None:
        trace = read_trace(Path(__file__).with_name("hosted-yield-3250ms.json"))
        normalize_reference(trace)
        polls = replay(trace)["monitors"]["t1"]["polls"]
        second = [p["observations"][1] for p in polls]
        self.assertEqual([r["snapshot"] for r in second], ["s1", "s1", "s2", "s2"])
        self.assertEqual(second[0]["poll_to_finish_us"], 3_255_000)
        self.assertNotIn("source_to_finish_us", second[0])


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


class HostedMonitorTests(unittest.TestCase):
    """Cross-check the hosted service against its timer callbacks and source changes."""

    @staticmethod
    def load(name: str) -> Record:
        path = Path(__file__).with_name(f"hosted-{name}.json")
        return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)

    def setUp(self) -> None:
        self.schedule = self.load("schedule")
        self.runs = {
            run: replay(self.load(run))["monitors"]["t1"]["polls"]
            for run in ("scan-2ms", "scan-3250ms", "yield-3250ms")
        }

    def test_one_pending_poll_after_three_ticks_then_normal_cadence(self) -> None:
        ticks = self.schedule["ticks_us"]
        self.assertEqual(ticks, list(range(1_000_000, 6_000_001, 1_000_000)))
        for run, polls in self.runs.items():
            with self.subTest(run=run):
                starts = [p["start_us"] for p in polls]
                if run == "scan-2ms":
                    self.assertEqual(starts, ticks)
                else:
                    end = starts[0] + polls[0]["duration_us"]
                    self.assertEqual(end, 4_256_000)
                    self.assertEqual(starts, [ticks[0], end, *ticks[4:]])
                self.assertEqual(polls[-2]["observations"][1]["source_to_finish_us"], 505_000)
                self.assertEqual(polls[-1]["observations"][1]["outcome"], "unchanged")

    def test_dashboard_registry_sees_latest_heartbeat_when_yielded(self) -> None:
        # The dashboard registry runs reuse the short and read-on-yield traces.
        path = Path(__file__).with_name("hosted-heartbeats.json")
        readbacks: list[Record] = json.loads(
            path.read_text(encoding="utf-8"), object_pairs_hook=unique
        )
        changes = [
            c for c in self.schedule["changes"] if c["worker"] == "w2" and c["snapshot"] != "s1"
        ]
        for state, change in zip(readbacks, changes, strict=True):
            self.assertEqual(state["worker"], "w2")
            self.assertEqual(state["snapshot"], change["snapshot"])
            self.assertEqual(state["last_heartbeat_us"], change["source_us"])
            self.assertEqual(state["active_tasks"], 1)
            self.assertEqual(state["processed_count"], 0)
            self.assertEqual(state["status"], "Online")

        for run, expected in (
            ("scan-2ms", ["s1", "s2", "s3", "s3", "s4", "s4"]),
            ("yield-3250ms", ["s3", "s3", "s4", "s4"]),
        ):
            with self.subTest(run=run):
                for poll, snapshot in zip(self.runs[run], expected, strict=True):
                    worker = next(o for o in poll["observations"] if o["worker"] == "w2")
                    self.assertEqual(worker["snapshot"], snapshot)
                    observed = poll["start_us"] + worker["observed_us"]
                    visible = [s for s in readbacks if s["last_heartbeat_us"] <= observed]
                    self.assertEqual(snapshot, visible[-1]["snapshot"] if visible else "s1")

    def test_shared_registry_open_scan_and_fresh_reads(self) -> None:
        # The storage-backed polls matched the scan-start traces byte for byte.
        sources = {
            c["snapshot"]: c["source_us"] for c in self.schedule["changes"] if c["worker"] == "w2"
        }
        for duration in ("2ms", "3250ms"):
            with self.subTest(first_send=duration):
                path = Path(__file__).with_name(f"shared-{duration}-visibility.json")
                samples: list[Record] = json.loads(
                    path.read_text(encoding="utf-8"), object_pairs_hook=unique
                )
                stale_at = []
                polls = self.runs[f"scan-{duration}"]
                for sample, poll in zip(samples, polls, strict=True):
                    row = next(o for o in poll["observations"] if o["worker"] == "w2")
                    start = poll["start_us"]
                    observed = start + row["observed_us"]
                    self.assertEqual(sample["poll_start_us"], start)
                    self.assertEqual(sample["observed_us"], observed)
                    active = sample["active_scan_heartbeat_us"]
                    self.assertEqual(active, sources[row["snapshot"]])
                    latest = max(t for t in sources.values() if t <= observed)
                    self.assertEqual(sample["lookup_heartbeat_us"], latest)
                    self.assertEqual(sample["fresh_scan_heartbeat_us"], latest)
                    if active != latest:
                        stale_at.append((observed, active, latest))
                expected = [] if duration == "2ms" else [(4_253_000, 900_000, 2_500_000)]
                self.assertEqual(stale_at, expected)

    def test_visible_snapshots_and_freshness(self) -> None:
        changes = {
            c["snapshot"]: c["source_us"] for c in self.schedule["changes"] if c["worker"] == "w2"
        }
        self.assertEqual(list(changes), ["s1", "s2", "s3", "s4"])
        # Snapshot, poll-to-finish and source-to-finish in milliseconds.
        expected = {
            "scan-2ms": [("s1", 7, 107), ("s2", 5, 505), ("s3", 5, 505), ("s4", 5, 505)],
            "scan-3250ms": [("s1", 3255, 3355), ("s3", 5, 1761), ("s4", 5, 505)],
            "yield-3250ms": [("s3", 3255, 1755), ("s4", 5, 505)],
        }
        for run, polls in self.runs.items():
            with self.subTest(run=run):
                sends = []
                for poll in polls:
                    row = poll["observations"][1]
                    self.assertEqual(row["worker"], "w2")
                    if row["outcome"] == "unchanged":
                        continue
                    self.assertEqual(row["outcome"], "sent")
                    self.assertEqual(row["observation_to_finish_us"], 2000)
                    finish = poll["start_us"] + row["poll_to_finish_us"]
                    age = finish - changes[row["snapshot"]]
                    self.assertEqual(row["source_to_finish_us"], age)
                    sends.append((row["snapshot"], row["poll_to_finish_us"], age))
                self.assertEqual(sends, [(s, p * 1000, a * 1000) for s, p, a in expected[run]])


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
