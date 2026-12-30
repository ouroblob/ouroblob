#!/usr/bin/env bash
# Runs the S3 tests of Ceph against a gateway, and compares the result with expected.txt.
# Usage: run.sh memory [arguments of pytest]
set -euo pipefail
cd "$(dirname "$0")"

store=$1
shift
keys=(main:main-secret alt:alt-secret tenant:tenant-secret)
work=$(mktemp -d)
container=ouroblob-s3-tests-$$

# Whatever happens, nothing stays behind
clean_up() {
    trap - EXIT
    docker rm --force "$container" > /dev/null 2>&1 || true
    [ -z "$(jobs -p)" ] || kill $(jobs -p) || true
    wait
    rm -rf "$work"
}
trap clean_up EXIT
trap 'exit 1' INT TERM

case $store in
    memory)
        cargo build --package ouroblob-gateway --example memory
        cargo run --quiet --package ouroblob-gateway --example memory -- 127.0.0.1:0 "${keys[@]}" \
            > "$work/address" &
        ;;
    *)
        echo "there is no such store: $store" >&2
        exit 2
        ;;
esac
until [ -s "$work/address" ]; do
    [ -n "$(jobs -pr)" ] || exit 1
    sleep 0.1
done
port=$(sed 's/.*://' "$work/address")
sed "s/PORT/$port/" s3tests.conf > "$work/s3tests.conf"

docker build --quiet --tag ouroblob-s3-tests . > /dev/null

# IAM, STS, SNS and the like have files of their own, which aren't wanted
run() {
    # In the background, as the shell only hears of signals between commands
    docker run --rm --name "$container" --network host \
        --volume "$PWD:/ouroblob:ro" --volume "$work/s3tests.conf:/s3tests.conf:ro" \
        --env S3TEST_CONF=/s3tests.conf --env PYTHONPATH=/ouroblob \
        --env PYTHONDONTWRITEBYTECODE=1 ouroblob-s3-tests \
        pytest -p expected -p no:cacheprovider --timeout 120 --quiet --tb short --disable-warnings \
        s3tests/functional/test_s3.py s3tests/functional/test_headers.py "$@" &
    wait $!
}
if [ $# -gt 0 ]; then
    run "$@"
    exit
fi
# This one is about all buckets there are, so nothing else can run
alone=test_list_buckets_paginated
run -k "$alone"
run --numprocesses 8 -k "not $alone"
