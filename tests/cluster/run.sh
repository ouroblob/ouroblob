#!/bin/sh
# Runs tests for long, in the image of the Dockerfile next to it. The last line of the
# output has the result, and so has the exit code.
#
#   run.sh sim [TEST...]      The simulated tests, or only those with such names. SEEDS says
#                             how many seeds (1000), FIRST_SEED which is the first (0). Without
#                             names, the slow ones of seeds.txt get only a part of the seeds.
#   run.sh random [TEST...]   Random input for all parsers. SECONDS_EACH says for how long each
#                             test runs (600).
#   run.sh consistency        Clients of a cluster that runs: see skills/testing/SKILL.md.
#   run.sh day                Clients that store objects for a day, and know what is in each.
#   run.sh day-faults         What disturbs the cluster meanwhile. day.sh starts them all.
#
# The pods of an indexed job share the work: each takes the seeds after those of the one
# before it. TESTS is the folder of the programs.
set -u
# A container often has 1024, and the simulator needs some for each process of a test
ulimit -n "$(ulimit -Hn)"
tests=${TESTS:-/tests}
index=${JOB_COMPLETION_INDEX:-0}
what=${1:?sim, random or consistency}
shift
log=$(mktemp)
start=$(date +%s)
failures=

# Runs a program of tests, and shows what it says only if it fails. $1 is what it runs with
run() {
    title=$1
    shift
    if "$@" > "$log" 2>&1; then return; fi
    echo "--- $title"
    cat "$log"
    # The simulator and the random input say which seed it was
    seeds=$(sed -n 's/.*`\(.*\)` failed with seed \([0-9]*\)$/\1 with seed \2/p; s/.*\(OUROBLOB_RANDOM_SEED=[0-9]*\)$/\1/p' "$log" | sort -u | paste -sd ' ')
    failures="$failures$title: ${seeds:-no seed}; "
}

case $what in
sim)
    seeds=${SEEDS:-1000}
    first=$((${FIRST_SEED:-0} + index * seeds))
    end=$((first + seeds))
    # Few at a time, as a test ends with the first seed that fails
    step=${STEP:-20}
    at=$first
    # Those that get only one of so many seeds: that number, the program and the test
    slow=$(mktemp)
    if [ $# = 0 ]; then
        grep -v "^#" "$tests/seeds.txt" > "$slow"
        while read -r share program name; do
            if ! [ "$share" -gt 1 ] || ! "$tests/sim/$program" --list --exact "$name" | grep -xF "$name: test" > /dev/null; then
                echo "result: FAILED. seeds.txt is wrong: $share $program $name"
                exit 2
            fi
        done < "$slow"
    fi
    while [ "$at" -lt "$end" ]; do
        count=$((end - at < step ? end - at : step))
        for program in "$tests"/sim/*; do
            name=$(basename "$program")
            export COMPIO_SIM_FIRST_SEED=$at COMPIO_SIM_SEEDS=$count
            # The names have no spaces
            # shellcheck disable=SC2046
            if grep -q " $name " "$slow"; then
                run "$name from seed $at" "$program" --exact $(awk -v p="$name" '$2 == p { print "--skip", $3 }' "$slow")
            else
                run "$name from seed $at" "$program" "$@"
            fi
            for share in $(awk -v p="$name" '$2 == p { print $1 }' "$slow" | sort -nu); do
                # The first ones of this pod, and always at least one
                from=$((first + (at - first + share - 1) / share))
                to=$((first + (at + count - first + share - 1) / share))
                [ "$from" -lt "$to" ] || continue
                export COMPIO_SIM_FIRST_SEED=$from COMPIO_SIM_SEEDS=$((to - from))
                # shellcheck disable=SC2046
                run "$name, slow ones, from seed $from" "$program" --exact \
                    $(awk -v p="$name" -v s="$share" '$2 == p && $1 == s { print $3 }' "$slow")
            done
        done
        at=$((at + count))
        echo "seeds $first to $((at - 1)) are done, after $(($(date +%s) - start)) s"
    done
    done="seeds $first to $((end - 1)) of all simulated tests, and fewer of $(wc -l < "$slow") slow ones"
    ;;
random)
    export OUROBLOB_RANDOM_SECONDS=${SECONDS_EACH:-600}
    # Far from those of the others, however many each of them gets through
    export OUROBLOB_RANDOM_SEED=$((${FIRST_SEED:-0} + index * 1000000000000))
    [ $# -gt 0 ] || set -- random::
    for program in "$tests"/random/*; do
        run "$(basename "$program")" "$program" --nocapture "$@"
        # How many inputs there were
        grep 'random inputs' "$log"
    done
    done="random input from seed $OUROBLOB_RANDOM_SEED, $OUROBLOB_RANDOM_SECONDS s for each test"
    ;;
consistency)
    # It says the result itself
    exec "$tests/ouroblob-consistency"
    ;;
day)
    exec "$tests/ouroblob-day"
    ;;
day-faults)
    exec "$tests/day-faults.sh"
    ;;
day-disk)
    # Makes the disk at /disk slow or full for so many seconds, and cleans up. With `clean`, it
    # does only that
    how=$1 seconds=$2 disk=${DISK:-/disk}
    file=$disk/of-the-day-test
    trap 'rm -f "$file"; exit 1' TERM INT
    rm -f "$file"
    end=$((start + seconds))
    case $how in
    full)
        # All that is free, and again what is given back meanwhile
        while [ "$(date +%s)" -lt "$end" ]; do
            touch "$file"
            free=$(df --output=avail -B1 "$disk" | tail -n 1)
            [ "$free" -le 4096 ] || fallocate -o "$(stat -c %s "$file")" -l "$free" "$file" 2> /dev/null ||
                dd if=/dev/zero of="$file" bs=1M count=64 oflag=append conv=notrunc 2> /dev/null
            sleep 1
        done
        ;;
    slow)
        # As much as it can do, past the cache
        while [ "$(date +%s)" -lt "$end" ]; do
            for part in 0 1 2 3; do
                dd if=/dev/zero of="$file" bs=4M count=64 seek=$((part * 64)) oflag=direct conv=notrunc 2> /dev/null &
            done
            wait
        done
        ;;
    esac
    df -h "$disk" | tail -n 1
    rm -f "$file"
    echo "result: ok. The disk was $how for $seconds s"
    exit
    ;;
*)
    echo "$0: unknown: $what" >&2
    exit 2
    ;;
esac

took="in $(($(date +%s) - start)) s"
if [ -n "$failures" ]; then
    echo "result: FAILED. $done $took: $failures"
    exit 1
fi
echo "result: ok. $done $took"
