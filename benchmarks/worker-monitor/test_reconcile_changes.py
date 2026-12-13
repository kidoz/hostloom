"""Contract checks for matching scheduled changes to the serial monitor."""

import json
import subprocess
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from reconcile_changes import reconcile
from replay import Record, unique

HERE = Path(__file__).parent


def hosted(name: str) -> Record:
    path = HERE / f"hosted-{name}.json"
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)


class ChangeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.schedule = hosted("schedule")
        self.trace = hosted("scan-2ms")
        self.monitor = self.trace["monitors"][0]
        self.polls = self.monitor["polls"]

    def test_full_hosted_runs_account_for_every_source_change_once(self) -> None:
        original = deepcopy(self.schedule)
        for name, skipped in (
            ("scan-2ms", []),
            ("scan-3250ms", ["s2"]),
            ("yield-3250ms", ["s1", "s2"]),
        ):
            with self.subTest(name=name):
                trace = hosted(name)
                report = reconcile(trace, self.schedule)
                changes = report["changes"]
                self.assertEqual(report["counts"]["sent"], 5 - len(skipped))
                self.assertEqual(sum(report["counts"].values()), 5)
                self.assertEqual(
                    [(c["worker"], c["snapshot"]) for c in changes if c["outcome"] == "skipped"],
                    [("w2", snapshot) for snapshot in skipped],
                )
                self.assertEqual(report["unclocked_observations"], [])
                self.assertEqual(
                    sum(len(c["observations"]) for c in changes),
                    2 * len(trace["monitors"][0]["polls"]),
                )
                self.assertEqual(
                    [o["outcome"] for o in changes[-1]["observations"]], ["sent", "unchanged"]
                )
        self.assertEqual(self.schedule, original)

    def test_failed_attempt_stays_failed_after_unchanged_observations(self) -> None:
        self.polls[0]["observations"][0]["send"]["outcome"] = "failed"
        report = reconcile(self.trace, self.schedule)
        self.assertEqual(report["counts"]["failed"], 1)
        self.assertEqual(report["counts"]["sent"], 4)
        change = report["changes"][0]
        self.assertEqual(change["outcome"], "failed")
        self.assertEqual(
            [o["outcome"] for o in change["observations"]], ["failed"] + ["unchanged"] * 5
        )

    def test_disabled_notifications_are_observed(self) -> None:
        self.monitor["enabled"] = False
        for poll in self.polls:
            for obs in poll["observations"]:
                obs.pop("send", None)
        report = reconcile(self.trace, self.schedule)
        self.assertEqual(report["counts"]["disabled"], 5)
        self.assertEqual(report["counts"]["skipped"], 0)

    def test_reused_snapshot_and_equal_source_times_are_distinct(self) -> None:
        self.schedule["changes"][3]["snapshot"] = "s1"
        for poll in self.polls[2:4]:
            poll["observations"][1]["snapshot"] = "s1"
        changes = reconcile(self.trace, self.schedule)["changes"]
        self.assertEqual([c["observations"][0]["poll"] for c in changes], [1, 1, 2, 3, 5])
        self.assertEqual([c["observations"][0]["position"] for c in changes], [1, 2, 2, 2, 2])

    def test_unchanged_first_match_is_separate_from_a_send(self) -> None:
        self.monitor["initial"] = {"w1": "s1"}
        first = self.polls[0]["observations"][0]
        first["changed"] = False
        del first["send"]
        report = reconcile(self.trace, self.schedule)
        self.assertEqual(report["counts"]["unchanged"], 1)
        self.assertEqual(report["counts"]["sent"], 4)

    def test_truncated_trace_does_not_infer_skips_across_boundaries(self) -> None:
        self.monitor.update(initial={"w1": "s1", "w2": "s2"}, polls=self.polls[2:4])
        self.schedule["changes"].append({"worker": "w3", "snapshot": "s1", "source_us": 3500000})
        changes = reconcile(self.trace, self.schedule)["changes"]
        self.assertEqual(
            [c.get("reason") for c in changes],
            [None, "before_trace", "before_trace", None, "after_trace", "no_newer_observation"],
        )

    def test_only_latest_initial_state_is_in_scope_at_cold_start(self) -> None:
        self.schedule["changes"].insert(0, {"worker": "w2", "snapshot": "s9", "source_us": 100000})
        changes = reconcile(hosted("yield-3250ms"), self.schedule)["changes"]
        self.assertEqual(changes[0]["reason"], "before_trace")
        self.assertEqual(changes[2]["outcome"], "skipped")

    def test_missing_clock_can_hide_a_send_before_an_unchanged_match(self) -> None:
        del self.polls[0]["observations"][0]["source_us"]
        del self.polls[1]["observations"][1]["source_us"]
        report = reconcile(self.trace, self.schedule)
        self.assertEqual(
            [c.get("reason") for c in report["changes"]],
            ["missing_source", None, "missing_source", None, None],
        )
        self.assertEqual([r["outcome"] for r in report["unclocked_observations"]], ["sent", "sent"])
        self.assertEqual(report["counts"]["unknown"], 2)
        self.assertEqual(report["counts"]["skipped"], 0)

    def test_no_source_clocks_produce_no_inferred_skips(self) -> None:
        for poll in self.polls:
            for obs in poll["observations"]:
                del obs["source_us"]
        report = reconcile(self.trace, self.schedule)
        self.assertEqual(report["counts"]["unknown"], 5)
        self.assertEqual(len(report["unclocked_observations"]), 12)

    def test_tenant_selection_is_explicit_and_isolated(self) -> None:
        second = hosted("yield-3250ms")["monitors"][0]
        second["tenant"] = "t2"
        self.trace["monitors"].append(second)
        self.trace.update(kind="capture", selection="most_changes")
        for tenant in (None, "t3"):
            with self.assertRaises(ValueError):
                reconcile(self.trace, self.schedule, tenant)
        result = reconcile(self.trace, self.schedule, "t2")
        self.assertEqual(
            (result["tenant"], result["kind"], result["counts"]["skipped"]), ("t2", "capture", 2)
        )

    def test_invalid_schedule_or_inconsistent_clock_fails(self) -> None:
        for ticks in ([], [1, 1], [2, 1], [False]):
            with self.assertRaises(ValueError):
                reconcile(self.trace, {**self.schedule, "ticks_us": ticks})
        for patch in ({"source_us": 900000}, {"source_us": False}, {"worker": "raw"}, {"extra": 0}):
            broken = deepcopy(self.schedule)
            broken["changes"][2].update(patch)
            with self.assertRaises(ValueError):
                reconcile(self.trace, broken)
        self.polls[0]["observations"][1]["source_us"] -= 1
        with self.assertRaisesRegex(ValueError, "absent from schedule"):
            reconcile(self.trace, self.schedule)

    def test_cli_and_duplicate_schedule_fields(self) -> None:
        command = [
            sys.executable,
            "-B",
            HERE / "reconcile_changes.py",
            HERE / "hosted-scan-3250ms.json",
        ]
        result = subprocess.run(
            [*command, HERE / "hosted-schedule.json"], check=True, capture_output=True
        )
        self.assertEqual(json.loads(result.stdout)["counts"]["skipped"], 1)
        with TemporaryDirectory() as root:
            invalid = Path(root) / "duplicate.json"
            invalid.write_text('{"ticks_us":[1],"ticks_us":[2],"changes":[]}', encoding="utf-8")
            bad = subprocess.run([*command, invalid], capture_output=True)
            self.assertEqual((bad.returncode, bad.stdout), (2, b""))
            self.assertIn(b"Duplicate JSON field", bad.stderr)


if __name__ == "__main__":
    unittest.main()
