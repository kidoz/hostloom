#!/usr/bin/env bash
# Run from the repository root with a control or ownership build directory and fresh process names.
set -euo pipefail
root=${1:?Supply the path printed by build.sh}
shift
if (( $# == 0 )); then
    set -- control-a profile-a profile-b control-b profile-c control-c control-d profile-d
fi
background="$root/background.csv"
if [[ ! -e "$background" ]]; then
    echo "process,sample,other_cpu_pct,build_test_cpu_pct" > "$background"
fi

sample_load() {
    ps -A -o pid=,%cpu=,comm= | awk -v excluded="$1" '
        $1 != excluded {
            total += $2
            if ($0 ~ /\.Tests|[tT]esthost|VBCSCompiler|MSBuild/) other += $2
        }
        END {printf "%.0f %.0f\n",total,other}'
}

for run in "$@"; do
    [[ "$run" =~ ^(profile|control|yield|isolation)-[a-z]$ && ! -e "$root/$run.csv" ]] || {
        echo "Expected a new process name such as control-a" >&2
        exit 1
    }
    mode=${run%-*}
    args=("$mode" ownership)
    if [[ "$mode" == yield || "$mode" == isolation ]]; then
        args=("$mode")
        mode=control
    fi
    ready=0
    for ((i=0;i<100;i++)); do
        read -r total other <<<"$(sample_load 0)"
        if ((total < 225 && other < 8)); then ready=$((ready+1)); else ready=0; fi
        if ((ready >= 2)); then break; fi
        sleep 2
    done
    if ((ready < 2)); then echo "Host still busy before $run" >&2; exit 2; fi
    echo "$run"
    dotnet "$root/$mode/src/HostLoom.Actors/bin/Release/net10.0/HostLoom.Actors.dll" "${args[@]}" > "$root/$run.csv" &
    tracked=$!
    index=0
    while kill -0 "$tracked" 2>/dev/null; do
        read -r total other <<<"$(sample_load "$tracked")"
        index=$((index+1))
        echo "$run,$index,$total,$other" >> "$background"
        sleep 1
    done
    wait "$tracked"
done
