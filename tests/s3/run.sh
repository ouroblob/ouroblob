#!/usr/bin/env bash
# Runs the S3 tests of Ceph against a gateway, and compares the result with expected.txt.
# Usage: run.sh memory|cluster [arguments of pytest]
#
# `memory` keeps the objects in the gateway. `cluster` starts three nodes with a disk each,
# which is only a folder here, and Oxia, so there are three copies of everything.
set -euo pipefail
cd "$(dirname "$0")"

store=${1:-}
if [ "$store" != memory ] && [ "$store" != cluster ]; then
    echo "usage: $0 memory|cluster [arguments of pytest]" >&2
    exit 2
fi
shift
target=$(cd ../.. && pwd)/target
# They stay until the next run
logs=$target/s3-tests/$store
rm -rf "$logs"
mkdir -p "$logs"
# The disks should be on a real one
work=$(mktemp -d "$target/s3-tests.XXXXXX")
tests=ouroblob-s3-tests-$$
oxia=ouroblob-s3-oxia-$$

# Whatever happens, nothing stays behind
clean_up() {
    trap - EXIT
    docker rm --force --volumes "$tests" "$oxia" > /dev/null 2>&1 || true
    [ -z "$(jobs -p)" ] || kill $(jobs -p) 2> /dev/null || true
    wait
    rm -rf "$work"
}
trap clean_up EXIT
trap 'exit 1' INT TERM

fail() {
    echo "$1" >&2
    tail -n 20 "$logs"/* >&2 || true
    exit 1
}

# Waits until a command succeeds, but not forever
wait_for() {
    for _ in $(seq 300); do
        ! "$@" > /dev/null 2>&1 || return 0
        sleep 0.1
    done
    fail "it took too long: $*"
}

# Finds a port so that nobody listens there and at the next three. The system gives higher
# ones to clients, so nobody takes them meanwhile
free_ports() {
    local port next
    while port=$((10000 + RANDOM % 4990)); do
        for next in 0 1 2 3; do
            ! (: < "/dev/tcp/127.0.0.1/$((port + next))") 2> /dev/null || continue 2
        done
        echo "$port"
        return
    done
}

start_memory() {
    cargo build --package ouroblob-gateway --example memory
    "$target/debug/examples/memory" 127.0.0.1:"$port" main:main-secret alt:alt-secret \
        tenant:tenant-secret > "$logs/gateway" 2>&1 &
}

start_cluster() {
    cargo build --package ouroblob-cli
    docker run --detach --name "$oxia" --publish 127.0.0.1::6648 oxia/oxia:0.18.0 \
        oxia standalone --shards 4 > /dev/null
    local address
    address=$(docker port "$oxia" 6648)
    for id in 1 2 3; do
        mkdir -p "$work/node$id/disk"
        cat > "$work/node$id.toml" << EOF
id = $id
oxia = { address = "$address", namespace = "default" }
dir = "$work/node$id"
allow_unmounted = true
server = { listen = "127.0.0.1:$((port + id))", slots = 2 }
EOF
        "$target/debug/ouroblob" node "$work/node$id.toml" > "$logs/node$id" 2>&1 &
    done
    for id in 1 2 3; do
        wait_for grep "the node runs" "$logs/node$id"
    done
    {
        echo "oxia = { address = \"$address\", namespace = \"default\" }"
        echo "gateway = { listen = \"127.0.0.1:$port\", keys = ["
        for user in main alt tenant; do
            echo "{ access_key = \"$user\", secret_key = \"$user-secret\" },"
        done
        echo "] }"
    } > "$work/gateway.toml"
    "$target/debug/ouroblob" gateway "$work/gateway.toml" > "$logs/gateway" 2>&1 &
}

port=$(free_ports)
"start_$store"
wait_for curl --fail --silent "http://127.0.0.1:$port/-/healthy"
sed "s/PORT/$port/" s3tests.conf > "$work/s3tests.conf"
image=ouroblob-s3-tests:$(sha256sum Dockerfile | cut -c 1-12)
docker image inspect "$image" > /dev/null 2>&1 || docker build --quiet --tag "$image" . > /dev/null

# IAM, STS, SNS and the like have files of their own, which aren't wanted
run() {
    # In the background, as the shell only hears of signals between commands
    docker run --rm --name "$tests" --network host \
        --volume "$PWD:/ouroblob:ro" --volume "$work/s3tests.conf:/s3tests.conf:ro" \
        --env S3TEST_CONF=/s3tests.conf --env PYTHONPATH=/ouroblob \
        --env PYTHONDONTWRITEBYTECODE=1 "$image" \
        pytest -p expected -p no:cacheprovider --timeout 120 --quiet --tb short \
        --disable-warnings s3tests/functional/test_s3.py s3tests/functional/test_headers.py "$@" &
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
