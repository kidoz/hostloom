#!/usr/bin/env bash
# Run from the repository root. Never patch the checkout.
set -euo pipefail

bench=benchmarks/actor-contention
modes=(control profile)
case "${1:-timing}" in
    control) modes=(control) ;;
    timing) probe=timing.patch ;;
    ownership) probe=ownership/timing.patch ;;
    *) echo "Expected control, timing or ownership" >&2; exit 1 ;;
esac
mkdir -p artifacts
root=$(mktemp -d artifacts/actor-contention.XXXXXXXX)
for mode in "${modes[@]}"; do
    src="$root/$mode/src"
    project="$src/HostLoom.Actors"
    mkdir -p "$project"
    cp Directory.Build.props Directory.Build.targets Directory.Packages.props "$root/$mode/"
    cp src/Experimental.props "$src/"
    cp src/HostLoom.Actors/{*.cs,*.csproj,packages.lock.json} "$project/"
    cp "$bench"/{Program,Probe,Isolation}.cs "$bench/ownership/Ownership.cs" "$project/"
    if [[ "$mode" == profile ]]; then
        patch -F 0 -d "$project" -p0 < "$bench/$probe" >&2
    fi
    dotnet build "$project" -c Release -p:OutputType=Exe -p:AllowUnsafeBlocks=true -p:RestoreLockedMode=true >&2
done
printf '%s\n' "$root"
