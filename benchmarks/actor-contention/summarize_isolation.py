"""Audit the isolation replay and compare conditions within the same process and trial."""

import csv
from argparse import ArgumentParser
from itertools import permutations
from pathlib import Path
from statistics import median

from summarize import Trial, quiet

SCENARIOS = ("alone", "burst", "slow")
PHASES = ("before", "during", "after")
type Replay = dict[tuple[str, str, str], Trial]


def validate(row: Trial) -> None:
    busy = row["actor"] == "busy"
    count = int(row["scheduled"])
    missed, full, accepted = (int(row[k]) for k in ("missed", "full", "accepted"))
    timely = [int(row[f"within_{us}us"]) for us in (50, 100, 1000)]
    if not (
        count == (500_000 if busy else 5000)
        and min(missed, full, accepted) >= 0
        and missed + full + accepted == count
        and accepted == int(row["completed"])
        and 0 <= timely[0] <= timely[1] <= timely[2] <= accepted
    ):
        raise ValueError(f"Inconsistent outcomes: {row}")
    if accepted:
        if not 0 <= float(row["p50_us"]) <= float(row["p99_us"]):
            raise ValueError(f"Invalid percentiles: {row}")
        for us, entries in zip((50, 100, 1000), timely, strict=True):
            for rank in (50, 99):
                delay = float(row[f"p{rank}_us"])
                if delay != us and (delay < us) != (100 * entries >= rank * accepted):
                    raise ValueError(f"Inconsistent delays: {row}")
    elif row["p50_us"] or row["p99_us"]:
        raise ValueError(f"Delay without a delivery: {row}")
    if busy and row["scenario"] == "slow":
        if not (float(row["wait_start_us"]) >= 0 and float(row["wait_us"]) > 0):
            raise ValueError(f"Invalid asynchronous turn: {row}")
    elif any(row[k] for k in ("wait_start_us", "wait_us", "low_entries_in_wait")):
        raise ValueError(f"Unexpected asynchronous turn: {row}")


def read(path: Path) -> list[Replay]:
    with path.open(encoding="utf-8", newline="") as stream:
        next(stream)  # Runtime metadata
        rows = list(csv.DictReader(stream))
    expected = {(s, "low", p) for s in SCENARIOS for p in PHASES}
    expected.update((s, "busy", "during") for s in ("burst", "slow"))
    groups: list[Replay] = []
    orders = set()
    for trial in range(1, 7):
        batch = [r for r in rows if r["trial"] == str(trial)]
        group = {(r["scenario"], r["actor"], r["phase"]): r for r in batch}
        if group.keys() != expected or len(batch) != len(expected):
            raise ValueError(f"Missing or repeated rows in {path}, trial {trial}")
        for row in batch:
            validate(row)
        progress = int(group["slow", "busy", "during"]["low_entries_in_wait"])
        if not 0 <= progress <= sum(int(group["slow", "low", p]["completed"]) for p in PHASES):
            raise ValueError(f"Invalid progress during the wait in {path}")
        groups.append(group)
        orders.add(tuple(dict.fromkeys(r["scenario"] for r in batch)))
    if len(rows) != len(expected) * 6 or orders != set(permutations(SCENARIOS)):
        raise ValueError(f"Incomplete or unbalanced process: {path}")
    return groups


def describe(rows: list[Trial]) -> None:
    def total(key: str) -> int:
        return sum(int(r[key]) for r in rows)

    def middle(key: str) -> float:
        values = [float(r[key]) for r in rows if r[key]]
        return median(values) if values else float("nan")

    scheduled = total("scheduled")
    print(
        f"{rows[0]['scenario']} {rows[0]['actor']} {rows[0]['phase']}"
        f" scheduled={scheduled} missed={total('missed')} full={total('full')}"
        f" completed={total('completed')} p50={middle('p50_us'):.3f} p99={middle('p99_us'):.3f} us",
        *(
            f"within {us} us={100 * total(f'within_{us}us') / scheduled:.4f}%"
            for us in (50, 100, 1000)
        ),
    )


def compare(groups: list[Replay], phase: str, left: str, right: str) -> None:
    pairs = [(g[left, "low", phase], g[right, "low", phase]) for g in groups]
    delays = [
        float(b["p99_us"]) - float(a["p99_us"]) for a, b in pairs if a["p99_us"] and b["p99_us"]
    ]
    shares = [
        100 * (int(b["within_100us"]) - int(a["within_100us"])) / int(a["scheduled"])
        for a, b in pairs
    ]
    print(f"{phase} {right} minus {left}", end=" ")
    if delays:
        print(
            f"p99={median(delays):+.3f} us ({min(delays):+.3f} to {max(delays):+.3f}),"
            f" higher in {sum(v > 0 for v in delays)}/{len(delays)}",
            end=" ",
        )
    print(
        f"within 100 us={median(shares):+.3f} pp, lower in {sum(v < 0 for v in shares)}/{len(shares)}"
    )


def main(folder: Path, quiet_only: bool) -> None:
    groups: list[Replay] = []
    for path in sorted(folder.glob("isolation-?.csv")):
        batch = read(path)
        if quiet_only and not quiet(folder, path.stem):
            print("Background activity excluded", path.stem)
            continue
        groups.extend(batch)
    if not groups:
        raise ValueError("No eligible trials")
    print(len(groups), "matched trials")
    for actor in ("low", "busy"):
        rows = [r for g in groups for r in g.values() if r["actor"] == actor]
        for key in ("scheduled", "missed", "full", "completed"):
            print(actor, key, sum(int(r[key]) for r in rows))
    for key in sorted(groups[0]):
        describe([g[key] for g in groups])
    for phase in PHASES:
        for left, right in (("alone", "burst"), ("alone", "slow"), ("burst", "slow")):
            compare(groups, phase, left, right)
    for field in ("wait_start_us", "wait_us", "low_entries_in_wait"):
        values = [float(g["slow", "busy", "during"][field]) for g in groups]
        print(field, "min/median/max", min(values), median(values), max(values))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument(
        "--quiet", action="store_true", help="Filter processes using background.csv"
    )
    args = parser.parse_args()
    main(args.folder, args.quiet)
