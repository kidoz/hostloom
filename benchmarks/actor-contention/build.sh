#!/usr/bin/env bash
# Run from the repository root. Never patch the checkout.
set -euo pipefail

bench=benchmarks/actor-contention
mkdir -p artifacts
root=$(mktemp -d artifacts/actor-contention.XXXXXXXX)
for mode in control profile; do
    src="$root/$mode/src"
    project="$src/HostLoom.Actors"
    mkdir -p "$project"
    cp Directory.Build.props Directory.Build.targets Directory.Packages.props "$root/$mode/"
    cp src/Experimental.props "$src/"
    cp src/HostLoom.Actors/{*.cs,*.csproj,packages.lock.json} "$project/"
    cp "$bench"/{Program,Probe}.cs "$project/"
    if [[ "$mode" == profile ]]; then
        patch -F 0 -d "$project" -p0 < "$bench/timing.patch" >&2
    fi
    dotnet build "$project" -c Release -p:OutputType=Exe -p:RestoreLockedMode=true >&2
done
printf '%s\n' "$root"
