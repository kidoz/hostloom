"""Contract checks for the serial monitor peak-window extractor."""

import json
import subprocess
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from extract_peak import STOP_REASONS, extract_peak
from replay import SELECTIONS, Record, replay, unique

HERE = Path(__file__).parent


def fixture(name: str = "recorded-example") -> Record:
    return json.loads((HERE / f"{name}.json").read_text(encoding="utf-8"), object_pairs_hook=unique)


class PeakTests(unittest.TestCase):
    def test_change_peak_includes_failed_sends_and_neighbors(self) -> None:
        source = fixture()
        window, report = extract_peak(source, "most_changes")
        info = report["monitors"]["t1"]
        self.assertEqual((info["first_poll"], info["peak_poll"], info["last_poll"]), (1, 2, 3))
        self.assertEqual((info["peak_score"], info["tied_peaks"]), (2, 1))
        self.assertEqual((info["missing_before"], info["missing_after"]), (0, 0))
        self.assertEqual(window["selection"], "fixture")
        self.assertEqual(report["selection"], "most_changes")
        self.assertEqual(window["monitors"][0]["polls"], source["monitors"][0]["polls"][:3])

    def test_peak_after_failure_and_removal_restores_state(self) -> None:
        source = fixture()
        # Make the final poll the longest by increasing only its post-scan work.
        source["monitors"][0]["polls"][-1]["end_us"] = 7000
        window, report = extract_peak(source, "longest_poll")
        self.assertEqual(window["monitors"][0]["initial"], {"w1": "s2", "w2": "s1"})
        info = report["monitors"]["t1"]
        self.assertEqual(
            (info["peak_poll"], info["peak_score"], info["missing_after"]), (4, 7000, 1)
        )
        first, last = replay(window)["monitors"]["t1"]["polls"]
        self.assertEqual(first["observations"][0]["outcome"], "unchanged")
        self.assertEqual(first["removed"], ["w2"])
        self.assertEqual(last["observations"][0]["outcome"], "sent")
        peak_only, _ = extract_peak(source, "longest_poll", neighbors=0)
        self.assertEqual(peak_only["monitors"][0]["initial"], {"w1": "s2"})

    def test_empty_scan_clears_state(self) -> None:
        source = fixture()
        polls = source["monitors"][0]["polls"]
        polls[2].update(observations=[], removed=["w1", "w2"])
        polls[3].update(end_us=7000, removed=[])
        window, _ = extract_peak(source, "longest_poll", neighbors=0)
        self.assertEqual(window["monitors"][0]["initial"], {})

    def test_earliest_tie_counts_unchanged_observations(self) -> None:
        trace = fixture("hosted-scan-2ms")
        window, report = extract_peak(trace)
        info = report["monitors"]["t1"]
        self.assertEqual((info["peak_poll"], info["tied_peaks"], info["peak_score"]), (1, 6, 2))
        self.assertEqual((info["missing_before"], info["missing_after"]), (1, 0))
        self.assertEqual(len(window["monitors"][0]["polls"]), 2)
        self.assertIsNone(info["source_truncated"])

    def test_disabled_changes_count_but_removals_do_not(self) -> None:
        trace = fixture("synthetic")
        monitor = trace["monitors"][0]
        monitor["enabled"] = False
        for poll in monitor["polls"]:
            for row in poll["observations"]:
                row.pop("send", None)
        _, report = extract_peak(trace, "most_changes")
        info = report["monitors"]["t1"]
        self.assertEqual((info["peak_score"], info["tied_peaks"]), (2, 1))

    def test_selection_methods_can_pick_three_different_polls(self) -> None:
        trace = fixture("synthetic")
        monitor = trace["monitors"][0]
        first, _, last = monitor["polls"]
        for row in first["observations"]:
            monitor["initial"][row["worker"]] = row["snapshot"]
            row["changed"] = False
            row.pop("send", None)
        last["end_us"] = 60000
        for method, expected in (
            ("most_observations", 1),
            ("most_changes", 2),
            ("longest_poll", 3),
        ):
            with self.subTest(method=method):
                _, report = extract_peak(trace, method)
                self.assertEqual(report["monitors"]["t1"]["peak_poll"], expected)

    def test_tenants_have_independent_peaks_and_stop_reasons(self) -> None:
        trace = fixture()
        other = fixture("synthetic")["monitors"][0]
        other["tenant"] = "t2"
        trace["monitors"].append(other)
        original = deepcopy(trace)
        window, report = extract_peak(
            trace, neighbors=0, stop_reasons={"t1": "exported", "t2": "poll-limit"}
        )
        a, b = window["monitors"]
        self.assertEqual(a["initial"], {"w1": "s1"})
        self.assertEqual(b["initial"], {"w3": "s1"})
        self.assertEqual(b["polls"][0]["observations"][1]["source_us"], 990000)
        t1, t2 = (report["monitors"][key] for key in ("t1", "t2"))
        self.assertEqual((t1["peak_poll"], t2["peak_poll"]), (2, 1))
        self.assertIs(t1["source_truncated"], False)
        self.assertIs(t2["source_truncated"], True)
        b["polls"][0]["observations"].clear()
        self.assertEqual(trace, original)

    def test_capture_selection_defaults_and_override(self) -> None:
        trace = fixture()
        trace.update(kind="capture", selection="most_changes")
        window, report = extract_peak(trace)
        self.assertEqual(window["kind"], "capture")
        self.assertEqual(report["selection"], "most_changes")
        revised, report = extract_peak(trace, "longest_poll")
        self.assertEqual(report["input_selection"], "most_changes")
        self.assertEqual(revised["selection"], "longest_poll")
        self.assertEqual(trace["selection"], "most_changes")
        with self.assertRaises(ValueError):
            replay(revised, cap=1000)

    def test_truncation_is_independent_of_missing_neighbors(self) -> None:
        for reason in STOP_REASONS:
            with self.subTest(reason=reason):
                _, report = extract_peak(fixture(), stop_reasons={"t1": reason})
                info = report["monitors"]["t1"]
                self.assertEqual(info["missing_after"], 0)
                self.assertIs(info["source_truncated"], reason != "exported")
        short = fixture()
        short["monitors"][0]["polls"] = short["monitors"][0]["polls"][:1]
        _, report = extract_peak(short, neighbors=3, stop_reasons={"t1": "exported"})
        info = report["monitors"]["t1"]
        self.assertEqual((info["missing_before"], info["missing_after"]), (3, 3))
        self.assertIs(info["source_truncated"], False)

    def test_all_reference_windows_match_full_replay(self) -> None:
        for name in (
            "synthetic",
            "recorded-example",
            "monitor-2ms",
            "monitor-50ms",
            "hosted-scan-2ms",
            "hosted-scan-3250ms",
            "hosted-yield-3250ms",
        ):
            trace = fixture(name)
            full = replay(trace)["monitors"]["t1"]["polls"]
            for method in SELECTIONS:
                for neighbors in (0, 1, 2):
                    with self.subTest(name=name, method=method, neighbors=neighbors):
                        window, report = extract_peak(trace, method, neighbors, include_delays=True)
                        info = report["monitors"]["t1"]
                        peak = info["peak_poll"] - 1
                        self.assertEqual(
                            replay(window)["monitors"]["t1"]["polls"],
                            full[max(0, peak - neighbors) : peak + neighbors + 1],
                        )
                        for poll in info["delay_comparison"]:
                            raw = trace["monitors"][0]["polls"][poll["poll"] - 1]
                            self.check_delays(raw, poll)

    def check_delays(self, raw: Record, poll: Record) -> None:
        prior = 0
        for obs, row in zip(raw["observations"], poll["observations"], strict=True):
            self.assertEqual(row["prior_send_us"], prior)
            self.assertEqual(row["other_before_observation_us"], obs["at_us"] - prior)
            if "send" in obs:
                send = obs["send"]
                self.assertEqual(row["poll_to_finish_us"], send["finish_us"])
                self.assertEqual(row["observation_to_finish_us"], send["finish_us"] - obs["at_us"])
                prior += send["finish_us"] - send["start_us"]

    def test_invalid_options_and_malformed_discarded_poll(self) -> None:
        for reasons in ({"t2": "exported"}, {"t1": "bad"}):
            with self.assertRaises(ValueError):
                extract_peak(fixture(), stop_reasons=reasons)
        with self.assertRaises(ValueError):
            extract_peak(fixture(), neighbors=-1)
        with self.assertRaises(ValueError):
            extract_peak(fixture(), "unknown")
        source = fixture()
        source["monitors"][0]["polls"][-1]["removed"] = []
        with self.assertRaisesRegex(ValueError, "poll 4"):
            extract_peak(source, neighbors=0)

    def test_cli_separates_trace_and_report_and_rejects_duplicate_metadata(self) -> None:
        command = [
            sys.executable,
            "-B",
            HERE / "extract_peak.py",
            HERE / "recorded-example.json",
            "--stop-reason",
            "t1=observation-limit",
        ]
        run = subprocess.run(command, capture_output=True, check=True)
        self.assertEqual(len(replay(json.loads(run.stdout))["monitors"]["t1"]["polls"]), 3)
        self.assertTrue(json.loads(run.stderr)["monitors"]["t1"]["source_truncated"])
        self.assertNotIn("delay_comparison", json.loads(run.stderr)["monitors"]["t1"])
        compared = subprocess.run([*command, "--compare-delays"], capture_output=True, check=True)
        self.assertEqual(compared.stdout, run.stdout)
        info = json.loads(compared.stderr)["monitors"]["t1"]
        self.assertTrue(info["source_truncated"])
        self.assertEqual([p["poll"] for p in info["delay_comparison"]], [1, 2, 3])
        bad = subprocess.run([*command, "--stop-reason", "t1=exported"], capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (2, b""))
        with TemporaryDirectory() as root:
            invalid = Path(root) / "duplicate.json"
            invalid.write_text('{"kind":"capture","kind":"synthetic"}', encoding="utf-8")
            bad = subprocess.run([*command[:3], invalid], capture_output=True)
            self.assertEqual((bad.returncode, bad.stdout), (2, b""))
            self.assertIn(b"Duplicate JSON field", bad.stderr)


class DelayComparisonTests(unittest.TestCase):
    def test_short_and_held_sends_explain_the_second_position(self) -> None:
        for duration, source_age in ((2, 107000), (3250, 3355000)):
            with self.subTest(duration=duration):
                trace = fixture(f"hosted-scan-{duration}ms")
                _, report = extract_peak(trace, "longest_poll", include_delays=True)
                info = report["monitors"]["t1"]
                self.assertEqual((info["missing_before"], info["missing_after"]), (1, 0))
                peak, neighbor = info["delay_comparison"]
                self.assertEqual(peak["with_source"], {"sent": 2, "failed": 0})
                second = peak["observations"][1]
                self.assertEqual(second["prior_send_us"], duration * 1000)
                self.assertEqual(second["other_before_observation_us"], 3000)
                self.assertEqual(second["observation_to_finish_us"], 2000)
                self.assertEqual(second["poll_to_finish_us"], duration * 1000 + 5000)
                self.assertEqual(second["source_to_finish_us"], source_age)
                self.assertNotIn("peak_minus_neighbor", second)
                later = neighbor["observations"][1]
                self.assertTrue(later["same_worker"])
                self.assertEqual(
                    later["peak_minus_neighbor"],
                    {
                        "prior_send_us": duration * 1000,
                        "other_before_observation_us": 0,
                        "observation_to_finish_us": 0,
                        "poll_to_finish_us": duration * 1000,
                        "source_to_finish_us": -398000 if duration == 2 else 1594000,
                    },
                )

    def test_failed_attempt_contributes_wait_but_no_success_pair(self) -> None:
        trace = fixture("monitor-50ms")
        trace["monitors"][0]["polls"][1]["observations"][1]["source_us"] = 2000000
        _, report = extract_peak(trace, neighbors=3, include_delays=True)
        peak, neighbor, _, empty = report["monitors"]["t1"]["delay_comparison"]
        self.assertEqual(
            neighbor["counts"],
            {
                "sent": 1,
                "failed": 1,
                "unchanged": 1,
                "disabled": 0,
                "removed": 1,
            },
        )
        self.assertEqual(neighbor["with_source"], {"sent": 0, "failed": 1})
        unchanged, failed, sent = neighbor["observations"]
        self.assertNotIn("poll_to_finish_us", unchanged)
        self.assertNotIn("peak_minus_neighbor", failed)
        self.assertEqual(failed["poll_to_finish_us"], 5000)
        self.assertEqual(sent["prior_send_us"], 2000)
        self.assertFalse(sent["same_worker"])
        self.assertEqual(peak["observations"][2]["prior_send_us"], 52000)
        self.assertEqual(sent["peak_minus_neighbor"]["poll_to_finish_us"], 50000)
        self.assertNotIn("source_to_finish_us", sent["peak_minus_neighbor"])
        self.assertEqual(empty["counts"]["removed"], 3)
        self.assertEqual(empty["observations"], [])

    def test_interior_peak_preserves_numbers_and_partial_clocks(self) -> None:
        trace = fixture("hosted-scan-2ms")
        trace.update(kind="capture", selection="longest_poll")
        polls = trace["monitors"][0]["polls"]
        polls[2]["end_us"] = 9000
        del polls[1]["observations"][1]["source_us"]
        _, report = extract_peak(trace, include_delays=True)
        before, peak, after = report["monitors"]["t1"]["delay_comparison"]
        self.assertEqual([p["poll"] for p in (before, peak, after)], [2, 3, 4])
        self.assertEqual(before["with_source"]["sent"], 0)
        diff = before["observations"][1]["peak_minus_neighbor"]
        self.assertEqual(diff["poll_to_finish_us"], 0)
        self.assertNotIn("source_to_finish_us", diff)
        self.assertNotIn("peak_minus_neighbor", after["observations"][1])

    def test_disabled_tenant_and_zero_neighbors(self) -> None:
        trace = fixture()
        other = fixture("synthetic")["monitors"][0]
        other.update(tenant="t2", enabled=False)
        for poll in other["polls"]:
            for row in poll["observations"]:
                row.pop("send", None)
        trace["monitors"].append(other)
        _, report = extract_peak(trace, neighbors=0, include_delays=True)
        (active,) = report["monitors"]["t1"]["delay_comparison"]
        (disabled,) = report["monitors"]["t2"]["delay_comparison"]
        self.assertEqual((active["poll"], disabled["poll"]), (2, 1))
        self.assertEqual(active["counts"]["sent"], 1)
        self.assertEqual(disabled["counts"]["disabled"], 2)
        self.assertEqual(disabled["counts"]["unchanged"], 1)
        for row in disabled["observations"]:
            self.assertEqual(row["prior_send_us"], 0)
            self.assertNotIn("observation_to_finish_us", row)


if __name__ == "__main__":
    unittest.main()
