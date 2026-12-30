#!/usr/bin/env bash
# Measures an S3 server with `warp`, and prints the median of several rounds.
# Usage: run.sh TARGET[,TARGET...] [WORKLOAD...]
#
# A target is one of those in servers.sh, which this starts, or `endpoint`, which runs
# already: see workload.sh for how the environment says where it is. `disk` is only the
# disk, without a server. The workloads are put, get, range, stat, delete, list and mixed:
# all if none is given.
#
# PERF_ROUNDS, PERF_DURATION, PERF_SIZES and PERF_CONCURRENCY change what is run. What was
# measured is added to PERF_RESULTS, a file. Several targets take turns in each round, so
# that whatever else the machine does disturbs all of them.
#
# It needs Docker, gawk, curl and zstd.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
source "$here/servers.sh"

IFS=, read -ra targets <<< "${1:?the target is missing}"
shift
workloads=("$@")
[ $# -gt 0 ] || workloads=(put get range stat delete list mixed)
read -ra sizes <<< "${PERF_SIZES:-4KiB 128KiB 1MiB 16MiB 128MiB}"
read -ra concurrency <<< "${PERF_CONCURRENCY:-1 16 64}"

mkdir -p "$root/target/perf"
work=$(mktemp -d "$root/target/perf/run-XXXXXX")
results=${PERF_RESULTS:-$work.tsv}

clean_up() {
    trap - EXIT
    stop_server
    rm -rf "$work"
}
# If this is killed, nothing else would remove the container
setsid sh -c '
    while kill -0 "$1" 2> /dev/null; do sleep 1; done
    [ -d "$2" ] || exit 0
    pkill -f "$2/data/" || true
    docker rm --force --volumes "ouroblob-perf-server-$1" $(docker ps --quiet --filter "volume=$2") > /dev/null 2>&1
    rm -rf "$2"
' sh "$$" "$work" < /dev/null > /dev/null 2>&1 &
# Not a job, as those end with each server
disown

trap clean_up EXIT
trap 'exit 1' INT TERM

# Prints the sizes that a workload is run with
sizes_of() {
    case $1 in
        put) echo "${sizes[@]}" ;;
        # 128 MiB is only there as an upload in parts
        get) echo "${sizes[@]/128MiB/}" ;;
        range) echo 16MiB ;;
        stat | delete | list) echo 4KiB ;;
        mixed) echo 128KiB ;;
        *) echo "there is no such workload: $1" >&2 && return 2 ;;
    esac
}

# Whether so many objects of a size fit into the memory of a small machine. A store in
# memory keeps all that it gets.
fits() {
    case $1-$2 in
        memory-16MiB | memory-128MiB) false ;;
        *-128MiB) [ "$3" -le 16 ] ;;
    esac
}

# Prints a line of a target with what is known of the round
record() {
    while read -r line; do printf '%s\t%s\t%s\t%s\n' "$target" "$round" "$load" "$line"; done | tee -a "$results"
}

measure_disk() {
    for size in "${sizes[@]/128MiB/}"; do
        [ -n "$size" ] || continue
        for many in "${concurrency[@]}"; do
            load=$(cut -d ' ' -f 1 /proc/loadavg)
            "$here/disk.sh" "$size" "$many" "$work" | record
        done
    done
}

measure() {
    local target=$1 workload size many load
    if [ "$target" = disk ]; then measure_disk; return; fi
    for workload in "${workloads[@]}"; do
        for size in $(sizes_of "$workload"); do
            # A new one each time, as what was deleted may still need its space
            [ "$target" = endpoint ] || start_server "$target"
            for many in "${concurrency[@]}"; do
                fits "$target" "$size" "$many" || continue
                load=$(cut -d ' ' -f 1 /proc/loadavg)
                "$here/workload.sh" "$workload" "$size" "$many" "$work" | record ||
                    echo "$target: $workload of $size, $many at once, has failed" >&2
                rm -f "$work"/*.csv.zst
            done
            stop_server
        done
    done
}

# Its keys are in the same variables as those of the others
[[ " ${targets[*]} " != *" endpoint "* || ${#targets[@]} = 1 ]] || { echo "measure an endpoint alone" >&2 && exit 2; }
for target in "${targets[@]}"; do
    if [ "$target" = endpoint ]; then check_endpoint; else build_server "$target"; fi
done
for round in $(seq "${PERF_ROUNDS:-3}"); do
    for target in "${targets[@]}"; do measure "$target"; done
done
echo
echo "The median and the spread of all rounds, also in $results:"
awk -f "$here/summary.awk" "$results"
