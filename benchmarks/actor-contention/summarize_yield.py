"""Compare adjacent baseline and yield-after-Full trials, keeping their original pairs."""

import csv
from argparse import ArgumentParser
from pathlib import Path
from statistics import median

from summarize import Trial, quiet

type Comparison = tuple[Trial, Trial]
DELAYS = ("delay_p50_us", "delay_p99_us", "delay_p999_us")
CUTOFFS = {f"within_{us}us": us for us in (1, 10, 25, 50, 75, 100, 150, 250, 1000)}


def validate_cutoffs(row: Trial, path: Path) -> None:
    fields = {k for k in row if k.startswith("within_")}
    if not fields:
        return  # Historical replay without cumulative counts.
    if fields != CUTOFFS.keys() or not all(row.get(k) for k in (*DELAYS, *CUTOFFS)):
        raise ValueError(f"Incomplete handler entry counts in {path}")
    completed = int(row["completed"])
    previous = 0
    for key, us in CUTOFFS.items():
        count = int(row[key])
        if not previous <= count <= completed:
            raise ValueError(f"Invalid cumulative count for {key} in {path}")
        # A printed percentile equal to the cutoff may have rounded down to it.
        for field, permille in zip(DELAYS, (500, 990, 999), strict=True):
            delay = float(row[field])
            if delay != us and (delay < us) != (count * 1000 >= completed * permille):
                raise ValueError(f"{key} disagrees with {field} in {path}")
        previous = count


def pairs(path: Path) -> list[Comparison]:
    with path.open(encoding="utf-8", newline="") as stream:
        next(stream)  # Runtime metadata
        rows = list(csv.DictReader(stream))
    expected = {
        (str(i), p, m) for i in range(1, 5) for p in ("1", "8") for m in ("baseline", "yield")
    }
    if (
        len(rows) != len(expected)
        or {(r["trial"], r["producers"], r["mode"]) for r in rows} != expected
    ):
        raise ValueError(f"Incomplete trials in {path}")
    for r in rows:
        offered, full = int(r["offered"]), int(r["full"])
        # Older yield replays predate the delay columns.
        if any(key in r for key in DELAYS):
            if not all(r.get(key) for key in DELAYS):
                raise ValueError(f"Incomplete delay percentiles in {path}")
            p50, p99, p999 = (float(r[key]) for key in DELAYS)
            if not 0 <= p50 <= p99 <= p999 <= float(r["elapsed_ms"]) * 1000 + 0.001:
                raise ValueError(f"Invalid delay percentiles in {path}: {r}")
        if not (
            0 <= full <= offered <= int(r["scheduled"])
            and offered + int(r["missed"]) == int(r["scheduled"]) == 1_000_000
            and offered - full == int(r["accepted"]) == int(r["completed"]) > 0
            and offered * 2 == int(r["offers_per_s"])
            and int(r["yield_calls"]) == (full if r["mode"] == "yield" else 0)
            and 0 <= int(r["long_gaps"]) <= int(r["busy_pairs"]) < int(r["completed"])
            and float(r["long_gap_us"]) >= 10 * int(r["long_gaps"])
        ):
            raise ValueError(f"Invalid trial in {path}: {r}")
        validate_cutoffs(r, path)
        r["id"] = path.stem.split("-")[-1] + r["trial"]

    result = []
    for first, second in zip(rows[::2], rows[1::2], strict=True):
        if first["id"] != second["id"] or first["producers"] != second["producers"]:
            raise ValueError(f"Nonadjacent pair in {path}")
        result.append((first, second) if first["mode"] == "baseline" else (second, first))
    return result


def same_rate(pair: Comparison) -> bool:
    rates = [int(r["offers_per_s"]) for r in pair]
    return 100 * max(rates) <= 103 * min(rates)


def describe_mode(group: tuple[Trial, ...]) -> None:
    def mid(key: str) -> float:
        return median(float(r[key]) for r in group)

    print(
        f"  {group[0]['mode']} offers/s={mid('offers_per_s'):,.0f}"
        f" missed={mid('missed') / 10000:.3f}% refused={mid('full') / 10000:.3f}%"
        f" completed={mid('completed') / 10000:.3f}% Full/offered={mid('full_pct'):.3f}%"
        f" gaps={mid('long_gaps'):g} gap_ms={mid('long_gap_us') / 1000:.3f}"
        f" max_us={mid('max_busy_us'):.3f} worst_us={max(float(r['max_busy_us']) for r in group):.3f}"
    )
    if DELAYS[0] in group[0]:
        print("  ", " ".join(f"{key}={mid(key):.3f}" for key in DELAYS))


def describe_delays(selected: list[Comparison]) -> None:
    for key in DELAYS:
        changes = [float(b[key]) - float(a[key]) for a, b in selected]
        print(
            f"  {key} change={median(changes):+.3f}"
            f" ({min(changes):+.3f} to {max(changes):+.3f}), lower in {sum(c < 0 for c in changes)}"
        )
    shorter = [(a, b) for a, b in selected if float(b["max_busy_us"]) < float(a["max_busy_us"])]
    faster = [
        (a, b) for a, b in shorter if all(float(b[key]) < float(a[key]) for key in DELAYS[1:])
    ]
    retained = sum(int(b["completed"]) >= int(a["completed"]) for a, b in faster)
    print(
        f"  shorter maximum gap={len(shorter)}, also lower p99 and p99.9={len(faster)},"
        f" also no fewer completions={retained}"
    )


def describe_cutoffs(selected: list[Comparison]) -> None:
    # Pool equally sized trials for the outcome breakdown. Preserve each pair for changes.
    for group in zip(*selected, strict=True):
        totals = {
            key: sum(int(row[key]) for row in group)
            for key in ("scheduled", "missed", "full", "completed", *CUTOFFS)
        }
        scheduled = totals["scheduled"]
        print(
            f"  {group[0]['mode']} scheduled={scheduled:,}"
            f" missed={100 * totals['missed'] / scheduled:.3f}%"
            f" refused={100 * totals['full'] / scheduled:.3f}%"
        )
        for key, us in CUTOFFS.items():
            timely = totals[key]
            late = totals["completed"] - timely
            print(
                f"    {us} us timely={100 * timely / scheduled:.3f}%"
                f" late={100 * late / scheduled:.3f}%"
            )
    for key, us in CUTOFFS.items():
        changes = [100 * (int(b[key]) - int(a[key])) / int(a["scheduled"]) for a, b in selected]
        print(
            f"  {us} us paired change={median(changes):+.3f} pp"
            f" ({min(changes):+.3f} to {max(changes):+.3f}), higher in {sum(c > 0 for c in changes)}"
        )


def describe(label: str, selected: list[Comparison]) -> None:
    print(label, len(selected), "pairs", " ".join(a["id"] for a, _ in selected))
    if not selected:
        return
    for group in zip(*selected, strict=True):
        describe_mode(group)
    changes = [(int(b["completed"]) - int(a["completed"])) / 10000 for a, b in selected]
    gaps = [(float(b["long_gap_us"]) - float(a["long_gap_us"])) / 1000 for a, b in selected]
    peaks = [float(b["max_busy_us"]) - float(a["max_busy_us"]) for a, b in selected]
    print(
        f"  paired completion change={median(changes):+.3f} pp"
        f" ({min(changes):+.3f} to {max(changes):+.3f}), higher in {sum(c > 0 for c in changes)}"
        f" gap_ms={median(gaps):+.3f}, longer in {sum(g > 0 for g in gaps)}"
        f" max_us={median(peaks):+.3f}, longer in {sum(p > 0 for p in peaks)}"
    )
    if DELAYS[0] in selected[0][0]:
        describe_delays(selected)
    if "within_1us" in selected[0][0]:
        describe_cutoffs(selected)


def main(folder: Path, suffixes: list[str], quiet_only: bool) -> None:
    selected = []
    if len(set(suffixes)) != len(suffixes):
        raise ValueError("Supply distinct process suffixes")
    paths = [folder / f"yield-{s}.csv" for s in suffixes] or sorted(folder.glob("yield-?.csv"))
    for path in paths:
        batch = pairs(path)
        if quiet_only and not quiet(folder, path.stem):
            print("Background activity excluded", path.stem)
            continue
        selected.extend(batch)
    if not selected:
        raise ValueError("No eligible trials")
    if len({DELAYS[0] in a for a, _ in selected}) != 1:
        raise ValueError("Analyze trials with and without delay percentiles separately")
    if len({"within_1us" in a for a, _ in selected}) != 1:
        raise ValueError("Analyze trials with and without handler entry counts separately")
    for key in ("scheduled", "missed", "offered", "full", "completed", "yield_calls"):
        print(key, sum(int(r[key]) for pair in selected for r in pair))
    for n in ("1", "8"):
        group = [pair for pair in selected if pair[0]["producers"] == n]
        describe("1 producer" if n == "1" else "8 producers", group)
        describe("Within 3%", [pair for pair in group if same_rate(pair)])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("suffixes", nargs="*", help="Process suffixes to include (default all)")
    parser.add_argument(
        "--quiet", action="store_true", help="Filter processes using background.csv"
    )
    args = parser.parse_args()
    main(args.folder, args.suffixes, args.quiet)
