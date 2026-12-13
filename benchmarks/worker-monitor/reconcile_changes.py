"""Reconcile one tenant's full serial monitor trace with an independent change schedule."""

import json
from argparse import ArgumentParser
from bisect import bisect_left
from collections import defaultdict
from itertools import pairwise
from pathlib import Path

from replay import Record, fields, items, micros, replay, require, token, unique


def read_schedule(schedule: Record) -> tuple[list[int], list[Record]]:
    fields(schedule, "ticks_us changes")
    ticks = [micros(t) for t in items(schedule["ticks_us"])]
    require(bool(ticks), "Expected at least one timer tick")
    require(all(a < b for a, b in pairwise(ticks)), "Unordered ticks")
    previous: dict[str, int] = {}
    changes = []
    for raw in items(schedule["changes"]):
        change = fields(raw, "worker snapshot source_us")
        worker = token(change["worker"], "w")
        token(change["snapshot"], "s")
        source = micros(change["source_us"])
        require(source > previous.get(worker, -1), "Source times must increase per worker")
        previous[worker] = source
        changes.append({**change, "observations": []})
    return ticks, changes


def reconcile(trace: Record, schedule: Record, tenant: str | None = None) -> Record:
    monitors = replay(trace)["monitors"]
    if tenant is None:
        require(len(monitors) == 1, "Specify --tenant for a multi-tenant trace")
        tenant = next(iter(monitors))
    require(tenant in monitors, "Unknown tenant")
    monitor = next(m for m in trace["monitors"] if m["tenant"] == tenant)
    polls = monitors[tenant]["polls"]
    start = polls[0]["start_us"]
    end = polls[-1]["start_us"] + polls[-1]["duration_us"]
    ticks, changes = read_schedule(schedule)
    by_key = {(c["worker"], c["snapshot"], c["source_us"]): c for c in changes}
    # At cold start only the version still current on the first tick was in scope.
    initial = {}
    if start == ticks[0] and not monitor["initial"]:
        for change in changes:
            if change["source_us"] <= start:
                initial[change["worker"]] = change["source_us"]

    latest_seen: dict[str, int] = {}
    unclocked = []
    missing: dict[tuple[str, str], list[tuple[int, int]]] = defaultdict(list)
    for number, (raw, poll) in enumerate(zip(monitor["polls"], polls, strict=True), 1):
        for obs, row in zip(raw["observations"], poll["observations"], strict=True):
            worker, snapshot = row["worker"], row["snapshot"]
            observed = poll["start_us"] + row["observed_us"]
            match = {
                "poll": number,
                "position": row["position"],
                "observed_at_us": observed,
                "outcome": row["outcome"],
            }
            if "source_us" not in obs:
                unclocked.append({"worker": worker, "snapshot": snapshot, **match})
                missing[worker, snapshot].append((observed, number))
                continue
            source = obs["source_us"]
            change = by_key.get((worker, snapshot, source))
            if change is None:
                raise ValueError(f"Poll {number}: clocked observation absent from schedule")
            latest_seen[worker] = max(source, latest_seen.get(worker, -1))
            change["observations"].append(match)

    counts = dict.fromkeys(("sent", "failed", "disabled", "unchanged", "skipped", "unknown"), 0)
    for change in changes:
        worker, snapshot, source = change["worker"], change["snapshot"], change["source_us"]
        matches = change["observations"]
        # An earlier clockless observation might have consumed this exact change.
        gaps = missing.get((worker, snapshot), [])
        i = bisect_left(gaps, (source, 0))
        reason = None
        if i < len(gaps) and (not matches or gaps[i][1] < matches[0]["poll"]):
            reason = "missing_source"
        elif matches:
            change["outcome"] = matches[0]["outcome"]
        elif source < start and source != initial.get(worker):
            reason = "before_trace"
        elif source > end:
            reason = "after_trace"
        elif latest_seen.get(worker, -1) <= source:
            reason = "no_newer_observation"
        else:
            change["outcome"] = "skipped"
        if reason:
            change.update(outcome="unknown", reason=reason)
        counts[change["outcome"]] += 1
    return {
        "kind": trace["kind"],
        "revision": trace["revision"],
        "tenant": tenant,
        "first_poll_us": start,
        "last_poll_end_us": end,
        "counts": counts,
        "changes": changes,
        "unclocked_observations": unclocked,
    }


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("schedule", type=Path)
    parser.add_argument(
        "--tenant", help="Tenant covered by the schedule (required for multiple tenants)"
    )
    args = parser.parse_args()
    try:
        trace = json.loads(args.trace.read_text(encoding="utf-8"), object_pairs_hook=unique)
        schedule = json.loads(args.schedule.read_text(encoding="utf-8"), object_pairs_hook=unique)
        report = reconcile(trace, schedule, args.tenant)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
