#!/usr/bin/env bash
# Measures values and journals through the Rust client, without a gateway, and prints the median of
# several rounds.
# Usage: values.sh [put|get|journal|slots...], all but `slots` if none is given.
#
# `slots` puts small values with more and more threads on nodes with many slots. Each slot has little
# memory for small requests then, so it shows when nodes begin to refuse them.
#
# PERF_ROUNDS, PERF_SECONDS, PERF_SIZES, PERF_CONCURRENCY and PERF_THREADS change what is run.
# PERF_BASE is another build of the program `measure`, such as that of an older commit. With
# PERF_STREAMS=1, it is this build, but small values take a stream of their own, as before 0.3.0. The
# two take turns, and change their places in each round, since the second one is often a bit faster.
# What was measured is added to PERF_RESULTS, a file.
#
# It needs Docker, gawk and curl, and a machine that does nothing else: see skills/testing.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
source "$here/servers.sh"

workloads=("$@")
[ $# -gt 0 ] || workloads=(put get journal)
read -ra sizes <<< "${PERF_SIZES:-100 4096 65536 1048576 67108864}"
read -ra concurrency <<< "${PERF_CONCURRENCY:-1 16 256}"

mkdir -p "$root/target/perf"
work=$(mktemp -d "$root/target/perf/values-XXXXXX")
results=${PERF_RESULTS:-$work.tsv}
clean_up() {
    trap - EXIT
    stop_server
    rm -rf "$work"
}
trap clean_up EXIT
trap 'exit 1' INT TERM

build_server cluster
cargo build --release --package ouroblob --example measure
programs=("this=$root/target/release/examples/measure")
[ -z "${PERF_BASE:-}" ] || programs+=("base=$PERF_BASE")
[ -z "${PERF_STREAMS:-}" ] || programs+=("streams=$root/target/release/examples/measure")
[ ${#programs[@]} -le 2 ] || { echo "PERF_BASE and PERF_STREAMS don't go together" >&2 && exit 2; }

# Prints the sum of a metric of all nodes for a kind of request, or the largest one of them. Prints
# `-` if they don't have it
nodes_say() {
    curl --silent --fail "${node_metrics[@]}" | awk -v name="$2" -v kind="$3" -v how="$1" '
        index($0, name "{") == 1 && index($0, "kind=\"" kind "\"") {
            found = 1; sum += $NF; if ($NF + 0 > most) most = $NF + 0
        }
        END { print found ? how == "sum" ? sum : most + 0 : "-" }'
}

# Runs a workload with each program, and prints a line with what is known of the round
measure() {
    local kind=$1 size=$2 many=$3 threads=$4 program name load line pids=() turns=("${programs[@]}")
    local before after most way=write
    [ "$kind" != get ] || way=read
    [ $((round % 2)) = 1 ] || turns=("${programs[-1]}" "${programs[0]}")
    [ ${#programs[@]} = 2 ] || turns=("${programs[0]}")
    # The nodes, but not Oxia, which runs in a container
    read -ra pids <<< "$(jobs -p | sed 's/^/pid=/' | tr '\n' ' ')"
    for program in "${turns[@]}"; do
        name=${program%%=*}
        load=$(cut -d ' ' -f 1 /proc/loadavg)
        before=$(nodes_say sum ouroblob_exchange_refused_total "$way")
        "${program#*=}" "$PERF_OXIA_ADDRESS" "$kind" "size=$size" "at_once=$many" "threads=$threads" \
            "seconds=${PERF_SECONDS:-20}" "streams=$([ "$name" = streams ] && echo 1 || echo 0)" \
            "${pids[@]}" > "$work/lines" || echo "$name: $kind of $size, $many at once, has failed" >&2
        after=$(nodes_say sum ouroblob_exchange_refused_total "$way")
        [ "$after" = - ] || after=$((after - before))
        # Since the nodes have started
        most=$(nodes_say most ouroblob_exchange_most_bytes "$way")
        while read -r line; do
            printf '%s%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$with" "$round" "$load" "$line" "$after" "$most"
        done < "$work/lines" | tee -a "$results"
    done
}

# With 64 MiB, more at once would only wait, and need memory
fits() { [ $(($1 * $2)) -le $((1 << 30)) ]; }

# What else to say about the program in the results
with=
for round in $(seq "${PERF_ROUNDS:-3}"); do
    for workload in "${workloads[@]}"; do
        case $workload in
            put | get)
                for size in "${sizes[@]}"; do
                    # A new one each time, as what was replaced may still need its space
                    start_server values
                    for many in "${concurrency[@]}"; do
                        fits "$size" "$many" || continue
                        measure "$workload" "$size" "$many" "${PERF_THREADS:-0}"
                    done
                    stop_server
                done
                ;;
            journal)
                start_server values
                for size in 100 4096; do
                    for many in "${concurrency[@]}"; do
                        measure journal "$size" "$many" "${PERF_THREADS:-0}"
                    done
                done
                stop_server
                ;;
            slots)
                for slots in 4 16 32; do
                    with=", $slots slots"
                    for threads in 1 2 4 8; do
                        for size in 4096 65536; do
                            # The most that a slot had never goes down
                            PERF_SLOTS=$slots start_server values
                            measure put "$size" $((threads * 256)) "$threads"
                            stop_server
                        done
                    done
                done
                with=
                ;;
            *) echo "there is no such workload: $workload" >&2 && exit 2 ;;
        esac
    done
done
echo
echo "The median and the spread of all rounds, also in $results:"
awk -f "$here/values.awk" "$results"
