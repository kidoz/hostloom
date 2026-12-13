"""Check the recorder against independent controlled traces from the same monitor runs."""

import json
from argparse import ArgumentParser
from pathlib import Path

from replay import Record, replay, unique


def read_trace(path: Path) -> Record:
    trace = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    replay(trace)
    return trace


def normalize_reference(trace: Record) -> None:
    """The monitor sees only yielded snapshots and has no independent source-change clock."""
    for monitor in trace["monitors"]:
        aliases: dict[str, dict[str, str]] = {}
        for poll in monitor["polls"]:
            for row in poll["observations"]:
                row.pop("source_us", None)
                tokens = aliases.setdefault(row["worker"], {})
                row["snapshot"] = tokens.setdefault(row["snapshot"], f"s{len(tokens) + 1}")
            poll["removed"].sort()


def compare(baseline: Path, disabled: Path, enabled: Path) -> None:
    references = sorted(baseline.glob("*-?*ms.json"))
    if not references:
        raise ValueError("Missing controlled traces")
    for path in references:
        if any((run / path.name).read_bytes() != path.read_bytes() for run in (disabled, enabled)):
            raise ValueError(f"Monitor behavior changed in {path.name}")
        reference = read_trace(path)
        captured = read_trace(enabled / f"recorded-{path.name}")
        normalize_reference(reference)
        for monitor in captured["monitors"]:
            for poll in monitor["polls"]:
                poll["removed"].sort()
        if captured != reference:
            raise ValueError(f"Recording differs from {path.name}")

    complete = read_trace(enabled / "lifecycle-complete.json")["monitors"][0]["polls"]
    for case, size in (("poll-limit", 3), ("observation-limit", 1), ("cancelled", 1)):
        prefix = read_trace(enabled / f"lifecycle-{case}.json")["monitors"][0]["polls"]
        if prefix != complete[:size]:
            raise ValueError(f"Incorrect complete polls retained for {case}")
    read_trace(enabled / "lifecycle-disabled-updates.json")
    print(f"Matched {len(references)} monitor runs and validated five lifecycle exports.")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("disabled", type=Path)
    parser.add_argument("enabled", type=Path)
    args = parser.parse_args()
    compare(args.baseline, args.disabled, args.enabled)
