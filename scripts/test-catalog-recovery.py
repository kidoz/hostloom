"""Rehearse process recovery or measure rollback of the file-backed catalog example."""

import argparse
import asyncio
import hashlib
import json
import math
import platform
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns

PROJECT = "HostLoom.Examples.Actors"
DLL = Path(__file__).resolve().parents[1] / f"examples/{PROJECT}/bin/Release/net10.0/{PROJECT}.dll"


def publish(directory: Path, version: int, items: str) -> None:
    (directory / f"eu-{version}.txt").write_text(items, encoding="utf-8")
    pending = directory / "eu.pending"
    pending.write_text(str(version), encoding="ascii")
    pending.replace(directory / "eu.current")


@asynccontextmanager
async def worker(directory: Path, dll: Path) -> AsyncIterator[asyncio.subprocess.Process]:
    child = await asyncio.create_subprocess_exec(
        "dotnet",
        str(dll),
        "--recover",
        str(directory),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        yield child
    finally:
        if child.returncode is None:
            child.kill()
        await asyncio.wait_for(child.wait(), timeout=10)


async def expect(child: asyncio.subprocess.Process, snapshot: bytes) -> None:
    assert child.stdout is not None
    line = await asyncio.wait_for(child.stdout.readline(), timeout=10)
    if line.rstrip() != snapshot:
        raise RuntimeError(f"Expected {snapshot!r}, received {line!r}")


async def check_recovery(dll: Path) -> None:
    with TemporaryDirectory(prefix="hostloom-recovery-") as temporary:
        directory = Path(temporary)
        publish(directory, 1, "books\n")
        async with worker(directory, dll) as first:
            await expect(first, b"eu 1 books")
            publish(directory, 2, "books\nmusic\n")
            assert first.stdin is not None
            first.stdin.write(b"refresh\n")
            await first.stdin.drain()
            await expect(first, b"eu 2 books, music")
            first.stdin.write(b"read\n")
            await first.stdin.drain()
            await expect(first, b"eu 2 books, music")
            (directory / "eu-3.txt").write_text("unpublished\n", encoding="utf-8")
            first.kill()
            if await asyncio.wait_for(first.wait(), timeout=10) == 0:
                raise RuntimeError("First worker exited normally.")
        async with worker(directory, dll) as second:
            await expect(second, b"eu 2 books, music")
            assert second.stdin is not None
            second.stdin.write(b"ready\nmetrics\n")
            await second.stdin.drain()
            await expect(second, b"Actor")
            assert second.stdout is not None
            counts = {
                (await asyncio.wait_for(second.stdout.readline(), timeout=10)).strip()
                for _ in range(3)
            }
            if counts != {
                b"hostloom.actors.full 0",
                b"hostloom.actors.ask_timeouts 0",
                b"hostloom.actors.faults 0",
            }:
                raise RuntimeError(f"Unexpected actor metrics: {counts!r}")
            (directory / "eu.current").unlink()
            second.stdin.write(b"rollback\nready\nread\nrefresh\n")
            await second.stdin.drain()
            for _ in range(4):
                await expect(second, b"Unavailable")
            publish(directory, 4, "music\n")
            second.stdin.write(b"rollback\nready\nrollback\n")
            await second.stdin.drain()
            await expect(second, b"eu 4 music")
            await expect(second, b"Semaphore")
            await expect(second, b"eu 4 music")
            second.stdin.close()
            if await asyncio.wait_for(second.wait(), timeout=10) != 0:
                raise RuntimeError("Replacement worker failed to shut down.")
    print("Cold restart recovered eu version 2 with books and music after the worker was killed.")
    print(
        "Rollback remained unavailable without a manifest and resumed on the semaphore at version 4."
    )


async def measure_rollback(dll: Path) -> float:
    with TemporaryDirectory(prefix="hostloom-timed-rollback-") as temporary:
        directory = Path(temporary)
        publish(directory, 1, "books\n")
        async with worker(directory, dll) as child:
            assert child.stdin is not None
            await expect(child, b"eu 1 books")
            child.stdin.write(b"ready\n")
            await child.stdin.drain()
            await expect(child, b"Actor")
            publish(directory, 2, "books\nmusic\n")

            start = perf_counter_ns()
            child.stdin.write(b"rollback\n")
            await child.stdin.drain()
            await expect(child, b"eu 2 books, music")
            child.stdin.write(b"read\n")
            await child.stdin.drain()
            await expect(child, b"eu 2 books, music")
            elapsed_ms = (perf_counter_ns() - start) / 1_000_000

            child.stdin.write(b"ready\n")
            await child.stdin.drain()
            await expect(child, b"Semaphore")
            child.stdin.close()
            if await asyncio.wait_for(child.wait(), timeout=10) != 0:
                raise RuntimeError("Timed catalog worker failed to shut down.")
            return elapsed_ms


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dll", type=Path, default=DLL, help="Catalog example DLL to launch")
    parser.add_argument("--timing-runs", type=int, help="Measure this many fresh worker processes")
    parser.add_argument(
        "--deadline-ms", type=float, help="Fail if any timed run exceeds this value"
    )
    args = parser.parse_args()
    if args.timing_runs is not None and args.timing_runs < 1:
        parser.error("--timing-runs must be positive")
    if args.deadline_ms is not None and (
        args.timing_runs is None or not math.isfinite(args.deadline_ms) or args.deadline_ms <= 0
    ):
        parser.error("--deadline-ms requires --timing-runs and a positive finite value")
    dll = args.dll.resolve()
    if not dll.is_file():
        parser.error(
            f"Missing catalog example DLL at {dll}. Build the Release example or use --dll."
        )

    if args.timing_runs is None:
        await check_recovery(dll)
        return 0

    with dll.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    samples = [await measure_rollback(dll) for _ in range(args.timing_runs)]
    within_deadline = None if args.deadline_ms is None else max(samples) <= args.deadline_ms
    print(
        json.dumps(
            {
                "fixture": "idle-file-backed-catalog",
                "platform": platform.platform(),
                "catalog_dll_sha256": digest,
                "rollback_to_verified_read_ms": samples,
                "deadline_ms": args.deadline_ms,
                "all_within_deadline": within_deadline,
            },
            indent=2,
        )
    )
    return 1 if within_deadline is False else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
