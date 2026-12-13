"""Compare control and profile processes by measured offer rate."""

import csv
from argparse import ArgumentParser
from functools import cache
from pathlib import Path
from statistics import mean, median

type Trial = dict[str, str]
type Pair = tuple[int, int]


def quiet(folder: Path, process: str) -> bool:
    with (folder / "background.csv").open(encoding="utf-8", newline="") as stream:
        samples = [r for r in csv.DictReader(stream) if r["process"] == process]
    if not samples:
        raise ValueError(f"No background samples for {process}")
    load = [int(r["other_cpu_pct"]) for r in samples]
    return (
        mean(load) <= 250
        and max(load) <= 450
        and all(int(r["build_test_cpu_pct"]) < 8 for r in samples)
    )


def validate_ownership(row: Trial) -> None:
    entries = int(row["long_entries"])
    wall = float(row["gate_us"])
    held = float(row["accepted_us"]) + float(row["full_us"])
    uncovered = float(row["uncovered_us"])
    if not (
        0 <= entries <= int(row["long_gaps"])
        and entries * 10 <= wall <= float(row["long_gap_us"])
        and abs(held + uncovered - wall) < 0.003
        and 0 <= float(row["off_min_us"]) <= float(row["off_max_us"]) <= wall
        and 0 <= float(row["overlap_min_us"]) <= float(row["overlap_max_us"]) <= held + 0.002
        and 0 <= float(row["residual_min_us"]) <= float(row["residual_max_us"]) <= uncovered
    ):
        raise ValueError(f"Inconsistent reader timing: {row}")


def read(path: Path, mode: str) -> list[Trial]:
    with path.open(encoding="utf-8", newline="") as stream:
        next(stream)  # Runtime metadata
        rows = list(csv.DictReader(stream))
    expected = {(str(i), p) for i in range(1, 7) for p in ("1", "8")}
    if len(rows) != len(expected) or {(r["trial"], r["producers"]) for r in rows} != expected:
        raise ValueError(f"Incomplete trials in {path}")
    for r in rows:
        offered = int(r["offered"])
        if not (
            r["mode"] == mode
            and offered + int(r["missed"]) == int(r["scheduled"]) == 1_000_000
            and offered - int(r["full"]) == int(r["accepted"]) == int(r["completed"]) > 0
            and offered * 2 == int(r["offers_per_s"])
            and bool(r["gate_us"]) == (mode == "profile")
        ):
            raise ValueError(f"Invalid trial in {path}: {r}")
        if "long_entries" in r and mode == "profile":
            validate_ownership(r)
        r["id"] = path.stem.split("-")[-1] + r["trial"]
    return rows


def match(left: list[Trial], right: list[Trial]) -> list[tuple[Trial, Trial]]:
    # Ordered by actual rate. Maximize pair count, then minimize total rate difference.
    a, b = ([int(r["offers_per_s"]) for r in group] for group in (left, right))

    @cache
    def best(i: int, j: int) -> tuple[int, int, list[Pair]]:
        if i == len(a) or j == len(b):
            return 0, 0, []
        skip = min(best(i + 1, j), best(i, j + 1))
        if 100 * max(a[i], b[j]) > 103 * min(a[i], b[j]):
            return skip
        count, distance, pairs = best(i + 1, j + 1)
        return min(skip, (count - 1, distance + abs(a[i] - b[j]), [(i, j), *pairs]))

    return [(left[i], right[j]) for i, j in best(0, 0)[2]]


def describe(rows: list[Trial]) -> None:
    def mid(key: str) -> float:
        return median(float(r[key]) for r in rows)

    def total(key: str) -> float:
        return sum(float(r[key]) for r in rows)

    print(
        f"  {rows[0]['mode']} x{rows[0]['producers']} n={len(rows)}"
        f" offers/s={mid('offers_per_s'):,.1f} completed/s={mid('completed_per_s'):,.1f}"
        f" Full={mid('full_pct'):.4f}% long gaps={mid('long_gap_us') / 1000:.3f} ms"
        f" ({total('long_gap_us') / (10 * total('elapsed_ms')):.2f}% of elapsed)"
    )
    if rows[0]["mode"] == "profile" and "long_entries" in rows[0]:
        gate = total("gate_us")
        print(f"  {total('long_entries'):.0f} long entries, {gate / 1000:.3f} ms")
        if gate:
            for key in ("accepted", "full", "uncovered"):
                print(f"  {key}={100 * total(key + '_us') / gate:.2f}%", end="")
            for key in ("off", "overlap", "residual"):
                low = 100 * total(key + "_min_us") / gate
                high = 100 * total(key + "_max_us") / gate
                print(f"  {key}={low:.2f}–{high:.2f}%", end="")
            print(" of long entry time")
    elif rows[0]["mode"] == "profile":
        for key in ("admission", "dequeue", "wake", "yield"):
            field = key + "_p99_us"
            if all(r[field] for r in rows):
                print(f"  {key} p99={mid(field):.3f} us", end="")
        print()
        if total("long_gap_us"):
            for key in ("gate", "wake", "yield"):
                print(f"  {key}={100 * total(key + '_us') / total('long_gap_us'):.2f}%", end="")
            print(" of long gaps")


def compare(left: list[Trial], right: list[Trial]) -> None:
    pairs = match(left, right)
    if not pairs:
        print("No matching rates")
        return
    changes = [
        100 * (int(after["completed_per_s"]) / int(before["completed_per_s"]) - 1)
        for before, after in pairs
    ]
    print("Pairs", " ".join(f"{before['id']}-{after['id']}" for before, after in pairs))
    print(f"  Change {median(changes):+.2f}% (range {min(changes):+.2f}% to {max(changes):+.2f}%)")
    describe([before for before, _ in pairs])
    describe([after for _, after in pairs])


def main(folder: Path, suffixes: list[str], quiet_only: bool) -> None:
    if len(set(suffixes)) != len(suffixes):
        raise ValueError("Supply distinct process suffixes")
    groups = {}
    for mode in ("control", "profile"):
        trials = []
        for suffix in suffixes:
            name = f"{mode}-{suffix}"
            batch = read(folder / f"{name}.csv", mode)
            if quiet_only and not quiet(folder, name):
                print(f"Background activity excluded {name}")
                continue
            trials.extend(batch)
        if not trials:
            raise ValueError(f"No eligible {mode} trials")
        for n in ("1", "8"):
            rows = sorted(
                (r for r in trials if r["producers"] == n), key=lambda r: int(r["offered"])
            )
            groups[mode, n] = rows
            describe(rows)
        print(f"One versus eight producers ({mode})")
        compare(groups[mode, "1"], groups[mode, "8"])
    for n in ("1", "8"):
        print(f"Control versus profile ({n})")
        compare(groups["control", n], groups["profile", n])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("suffixes", nargs="+")
    parser.add_argument(
        "--quiet", action="store_true", help="Filter processes using background.csv"
    )
    args = parser.parse_args()
    main(args.folder, args.suffixes, args.quiet)
