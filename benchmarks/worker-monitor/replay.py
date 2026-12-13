"""Replay a serial worker monitor on an anonymized poll timeline, without wall-clock waits."""

import json
import re
from argparse import ArgumentParser
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

type Record = dict[str, Any]
SELECTIONS = ("most_observations", "most_changes", "longest_poll")


def unique(pairs: list[tuple[str, Any]]) -> Record:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON field")
    return result


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def fields(obj: object, names: str, optional: str = "") -> Record:
    if not isinstance(obj, dict):
        raise ValueError("Expected an object")
    required = set(names.split())
    require(required <= obj.keys() <= required.union(optional.split()), f"Expected fields {names}")
    return obj


def items(value: object) -> list[Any]:
    if not isinstance(value, list):
        raise ValueError("Expected an array")
    return value


def token(value: object, prefix: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(prefix + r"[1-9][0-9]*", value):
        raise ValueError(f"Expected a {prefix} pseudonym")
    return value


def micros(value: object) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Expected nonnegative integer microseconds")
    return value


def replay_poll(poll: Record, snapshots: dict[str, str], enabled: bool, cap: int | None) -> Record:
    start = micros(poll["start_us"])
    cleanup = micros(poll["cleanup_us"])
    scan_end = micros(poll["scan_end_us"])
    end = micros(poll["end_us"])
    require(cleanup <= scan_end <= end, "Invalid poll boundaries")
    cursor = cleanup
    seen: set[str] = set()
    rows: list[Record] = []
    recorded_send_us = saved = 0
    first = True
    for position, raw in enumerate(items(poll["observations"]), 1):
        obs = fields(raw, "worker snapshot changed at_us", "source_us send")
        worker = token(obs["worker"], "w")
        require(worker not in seen, "Repeated worker in a scan")
        seen.add(worker)
        at = micros(obs["at_us"])
        require(cursor <= at <= scan_end, "Observation outside serial scan order")
        cursor = at
        snapshot = token(obs["snapshot"], "s")
        changed = snapshots.get(worker) != snapshot
        require(obs["changed"] is changed, "Change flag disagrees with snapshot")
        require(("send" in obs) == (changed and enabled), "Unexpected or missing notification")
        # A failed notification still consumes the change.
        snapshots[worker] = snapshot
        observed = at - saved
        row: Record = {
            "position": position,
            "worker": worker,
            "snapshot": snapshot,
            "observed_us": observed,
            "prior_send_us": recorded_send_us - saved,
            "outcome": "disabled" if changed else "unchanged",
        }
        rows.append(row)
        if "source_us" in obs:
            require(micros(obs["source_us"]) <= start + observed, "Observation precedes source")
        if "send" not in obs:
            continue
        send = fields(obs["send"], "start_us finish_us outcome")
        begin = micros(send["start_us"])
        finish = micros(send["finish_us"])
        require(at <= begin <= finish <= scan_end, "Invalid notification boundaries")
        require(send["outcome"] in ("sent", "failed"), "Unknown notification outcome")
        cursor = finish
        # Keep every gap outside the first send fixed, including time spent scanning.
        duration = finish - begin
        recorded_send_us += duration
        if first and cap is not None:
            saved = max(0, duration - cap)
        first = False
        completed = finish - saved
        row.update(
            outcome=send["outcome"],
            poll_to_finish_us=completed,
            observation_to_finish_us=completed - observed,
        )
        if "source_us" in obs:
            row["source_to_finish_us"] = start + completed - obs["source_us"]

    removed = [token(w, "w") for w in items(poll["removed"])]
    require(sorted(removed) == sorted(snapshots.keys() - seen), "Removal list disagrees with scan")
    for worker in removed:
        del snapshots[worker]
    return {
        "start_us": start,
        "duration_us": end - saved,
        "scan_work_us": scan_end - cleanup - recorded_send_us,
        "removed": removed,
        "observations": rows,
    }


def summarize(rows: list[Record]) -> Record:
    result: Record = {"counts": dict(Counter(r["outcome"] for r in rows))}
    for key in ("poll_to_finish_us", "observation_to_finish_us", "source_to_finish_us"):
        values = sorted(r[key] for r in rows if r["outcome"] == "sent" and key in r)
        if values:
            result[key] = {"samples": len(values), "p99": values[(99 * len(values) - 1) // 100]}
    return result


def replay(trace: Record, cap: int | None = None) -> Record:
    fields(trace, "version kind revision selection monitors")
    require(type(trace["version"]) is int and trace["version"] == 1, "Unsupported trace version")
    require(trace["kind"] in ("synthetic", "capture"), "Invalid trace kind")
    synthetic = trace["kind"] == "synthetic"
    if cap is not None:
        require(synthetic, "Only synthetic traces support a first-send cap")
        micros(cap)
    require(
        isinstance(trace["revision"], str)
        and bool(re.fullmatch(r"[a-f0-9]{7,40}", trace["revision"])),
        "Expected a source revision",
    )
    require(
        trace["selection"] in (("fixture",) if synthetic else SELECTIONS),
        "Missing or invalid selection method",
    )
    monitors: dict[str, Record] = {}
    for raw in items(trace["monitors"]):
        monitor = fields(raw, "tenant interval_us enabled initial polls")
        tenant = token(monitor["tenant"], "t")
        require(tenant not in monitors, "Repeated tenant")
        require(micros(monitor["interval_us"]) > 0, "Invalid poll interval")
        require(type(monitor["enabled"]) is bool, "Invalid notification setting")
        initial = monitor["initial"]
        if not isinstance(initial, dict):
            raise ValueError("Expected initial snapshots")
        snapshots = {token(w, "w"): token(s, "s") for w, s in initial.items()}
        polls: list[Record] = []
        by_position: dict[int, list[Record]] = defaultdict(list)
        previous_end = 0
        for index, raw_poll in enumerate(items(monitor["polls"]), 1):
            try:
                poll = fields(
                    raw_poll, "start_us cleanup_us scan_end_us end_us observations removed"
                )
                require(micros(poll["start_us"]) >= previous_end, "Overlapping polls")
                result = replay_poll(poll, snapshots, monitor["enabled"], cap)
                previous_end = poll["start_us"] + poll["end_us"]
            except ValueError as exc:
                raise ValueError(f"{tenant}, poll {index}: {exc}") from exc
            polls.append(result)
            for row in result["observations"]:
                by_position[row["position"]].append(row)
        require(bool(polls), "No polls")
        monitors[tenant] = {
            "interval_us": monitor["interval_us"],
            "enabled": monitor["enabled"],
            "polls": polls,
            "by_position": {str(k): summarize(v) for k, v in by_position.items()},
        }
    require(bool(monitors), "No monitors")
    return {
        "kind": trace["kind"],
        "revision": trace["revision"],
        "selection": trace["selection"],
        "first_send_cap_us": cap,
        "monitors": monitors,
    }


def main() -> None:
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("--first-send-cap-us", type=int)
    args = parser.parse_args()
    try:
        trace = json.loads(args.trace.read_text(encoding="utf-8"), object_pairs_hook=unique)
        report = replay(trace, args.first_send_cap_us)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
