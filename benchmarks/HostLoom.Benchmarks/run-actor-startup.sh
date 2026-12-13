#!/usr/bin/env bash
# Build the Release benchmark once before running this matrix.
set -euo pipefail

dll="$(dirname "$0")/bin/Release/net10.0/HostLoom.Benchmarks.dll"
populations=(0 1 100 1000 10000)
capacities=(1 64 1024)
cases=$((${#populations[@]} * ${#capacities[@]}))

echo 'trial,pid,runtime,server_gc,actors,capacity,system_ms,spawn_ms,first_reply_ms,live_managed_bytes,working_set_bytes,drained'
for ((trial = 1; trial <= 9; trial++)); do
    for ((i = 0; i < cases; i++)); do
        # Rotate the starting case and interleave capacities and population sizes.
        index=$(((i * 7 + trial - 1) % cases))
        count=${populations[index / ${#capacities[@]}]}
        capacity=${capacities[index % ${#capacities[@]}]}
        row=$(dotnet "$dll" --actor-startup "$count" "$capacity")
        printf '%s,%s\n' "$trial" "$row"
    done
done
