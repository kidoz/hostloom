"""Write a replayable peak window to stdout and its selection report to stderr."""

import json
import sys
from argparse import ArgumentParser
from copy import deepcopy
from pathlib import Path

from replay import SELECTIONS, Record, replay, require, unique

STOP_REASONS = {
    "exported",
    "poll-limit",
    "observation-limit",
    "configuration-changed",
    "invalid-worker",
    "interrupted",
}


def score(poll: Record, selection: str) -> int:
    if selection == "most_observations":
        return len(poll["observations"])
    if selection == "most_changes":
        return sum(row["changed"] for row in poll["observations"])
    return poll["end_us"]


def extract_peak(
    trace: Record,
    selection: str | None = None,
    neighbors: int = 1,
    stop_reasons: dict[str, str] | None = None,
) -> tuple[Record, Record]:
    require(type(neighbors) is int and neighbors >= 0, "Expected a nonnegative neighbor count")
    full = replay(trace)["monitors"]
    if selection is None:
        selection = trace["selection"] if trace["kind"] == "capture" else "most_observations"
    require(selection in SELECTIONS, "Unknown peak selection")
    reasons = stop_reasons or {}
    require(reasons.keys() <= full.keys(), "Stop reason supplied for an unknown tenant")
    require(all(r in STOP_REASONS for r in reasons.values()), "Unknown recorder stop reason")

    monitors: list[Record] = []
    summaries: dict[str, Record] = {}
    expected: dict[str, list[Record]] = {}
    for monitor in trace["monitors"]:
        tenant = monitor["tenant"]
        polls = monitor["polls"]
        scores = [score(poll, selection) for poll in polls]
        peak = scores.index(max(scores))
        first = max(0, peak - neighbors)
        end = min(len(polls), peak + neighbors + 1)

        # Full replay validated every removal list. After a complete scan, the state
        # is exactly what it yielded, including changes whose notifications failed.
        if first:
            initial = {row["worker"]: row["snapshot"] for row in polls[first - 1]["observations"]}
        else:
            initial = monitor["initial"].copy()
        monitors.append({**monitor, "initial": initial, "polls": deepcopy(polls[first:end])})
        expected[tenant] = full[tenant]["polls"][first:end]
        reason = reasons.get(tenant)
        summaries[tenant] = {
            "total_polls": len(polls),
            "first_poll": first + 1,
            "peak_poll": peak + 1,
            "last_poll": end,
            "peak_start_us": polls[peak]["start_us"],
            "peak_score": scores[peak],
            "tied_peaks": scores.count(scores[peak]),
            "missing_before": neighbors - (peak - first),
            "missing_after": neighbors - (end - peak - 1),
            "stop_reason": reason,
            "source_truncated": None if reason is None else reason != "exported",
        }

    window = {**trace, "monitors": monitors}
    if trace["kind"] == "capture":
        window["selection"] = selection
    checked = replay(window)["monitors"]
    for tenant, rows in expected.items():
        require(checked[tenant]["polls"] == rows, f"{tenant}: window replay diverged")
    return window, {
        "kind": trace["kind"],
        "revision": trace["revision"],
        "input_selection": trace["selection"],
        "selection": selection,
        "neighbors": neighbors,
        "monitors": summaries,
    }


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument(
        "--selection", choices=SELECTIONS, help="Defaults to capture selection or most_observations"
    )
    parser.add_argument("--neighbors", type=int, default=1, help="Polls on each side (default 1)")
    parser.add_argument(
        "--stop-reason",
        metavar="TENANT=REASON",
        action="append",
        default=[],
        help="Recorder status, once per tenant when known (for example t1=poll-limit)",
    )
    args = parser.parse_args()
    try:
        reasons: dict[str, str] = {}
        for entry in args.stop_reason:
            tenant, separator, reason = entry.partition("=")
            require(bool(separator), "Expected TENANT=REASON")
            require(tenant not in reasons, "Duplicate tenant stop reason")
            reasons[tenant] = reason
        trace = json.loads(args.trace.read_text(encoding="utf-8"), object_pairs_hook=unique)
        window, report = extract_peak(trace, args.selection, args.neighbors, reasons)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2), file=sys.stderr)
    print(json.dumps(window, indent=2))


if __name__ == "__main__":
    main()
