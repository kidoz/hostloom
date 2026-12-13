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
                        window, report = extract_peak(trace, method, neighbors)
                        peak = report["monitors"]["t1"]["peak_poll"] - 1
                        self.assertEqual(
                            replay(window)["monitors"]["t1"]["polls"],
                            full[max(0, peak - neighbors) : peak + neighbors + 1],
                        )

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
        bad = subprocess.run([*command, "--stop-reason", "t1=exported"], capture_output=True)
        self.assertEqual((bad.returncode, bad.stdout), (2, b""))
        with TemporaryDirectory() as root:
            invalid = Path(root) / "duplicate.json"
            invalid.write_text('{"kind":"capture","kind":"synthetic"}', encoding="utf-8")
            bad = subprocess.run([*command[:3], invalid], capture_output=True)
            self.assertEqual((bad.returncode, bad.stdout), (2, b""))
            self.assertIn(b"Duplicate JSON field", bad.stderr)


if __name__ == "__main__":
    unittest.main()
