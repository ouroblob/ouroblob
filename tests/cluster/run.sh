#!/bin/sh
# Runs tests for long, in the image of the Dockerfile next to it. The last line of the
# output has the result, and so has the exit code.
#
#   run.sh sim [TEST...]      The simulated tests, or only those with such names. SEEDS says
#                             how many seeds (1000), FIRST_SEED which is the first (0).
#   run.sh random [TEST...]   Random input for all parsers. SECONDS_EACH says for how long each
#                             test runs (600).
#   run.sh consistency        Clients of a cluster that runs: see skills/testing/SKILL.md.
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
    while [ "$at" -lt "$end" ]; do
        count=$((end - at < step ? end - at : step))
        export COMPIO_SIM_FIRST_SEED=$at COMPIO_SIM_SEEDS=$count
        for program in "$tests"/sim/*; do
            run "$(basename "$program") from seed $at" "$program" "$@"
        done
        at=$((at + count))
        echo "seeds $first to $((at - 1)) are done, after $(($(date +%s) - start)) s"
    done
    done="seeds $first to $((end - 1)) of all simulated tests"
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
