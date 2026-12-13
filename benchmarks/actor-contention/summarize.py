"""Compare two control and two profile processes by measured offer rate."""

import csv
from functools import cache
from pathlib import Path
from statistics import median
from sys import argv

type Trial = dict[str, str]
type Pair = tuple[int, int]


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
    if rows[0]["mode"] == "profile":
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


def main(folder: Path, first: str, second: str) -> None:
    if first == second:
        raise ValueError("Supply two different process suffixes")
    groups = {}
    for mode in ("control", "profile"):
        trials = [r for s in (first, second) for r in read(folder / f"{mode}-{s}.csv", mode)]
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
    main(Path(argv[1]), argv[2], argv[3])
