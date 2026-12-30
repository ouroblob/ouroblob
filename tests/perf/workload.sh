#!/usr/bin/env bash
# Runs one workload of `warp` against an S3 server, and prints a line for each kind of
# request: the workload, the size, how many at once, the kind, and what measure.awk says.
# Usage: workload.sh WORKLOAD SIZE CONCURRENCY DIRECTORY
#
# Where the server is comes from the environment, so that no key is in an argument:
# PERF_ENDPOINT (a URL), PERF_REGION, PERF_BUCKET, PERF_ACCESS_KEY, PERF_SECRET_KEY and
# maybe PERF_SESSION_TOKEN. Everything in the bucket is deleted!
set -euo pipefail

workload=$1 size=$2 concurrency=$3 dir=$4
here=$(dirname "$0")
image=minio/warp:v1.3.1@sha256:72ae1b02216b51bd102b73a6923b597c092a5acc7a655c936c2f31bee897a7c5

export WARP_HOST=${PERF_ENDPOINT#*://} WARP_REGION=$PERF_REGION
export WARP_ACCESS_KEY=$PERF_ACCESS_KEY WARP_SECRET_KEY=$PERF_SECRET_KEY
export WARP_SESSION_TOKEN=${PERF_SESSION_TOKEN:-}
case $PERF_ENDPOINT in
    https://*) export WARP_TLS=true ;;
    http://*) export WARP_TLS=false ;;
    *) echo "PERF_ENDPOINT must start with http:// or https://" >&2 && exit 2 ;;
esac

# How many objects there are to read: fewer if they are large
case $size in
    *KiB) objects=500 ;;
    1MiB) objects=200 ;;
    *) objects=64 ;;
esac
args=(--obj.size "$size")
case $workload in
    put) kind=put ;;
    get | stat | mixed) kind=$workload args+=(--objects "$objects") ;;
    range) kind=get args+=(--objects "$objects" --range-size "${PERF_RANGE:-65536}") ;;
    # Each lists 200 objects of its own
    list) kind=list args+=(--objects $((concurrency * 200)) --max-keys 1000) ;;
    # It ends when all are deleted
    delete) kind=delete args+=(--objects $((concurrency * 100 + 400)) --batch 1) ;;
    *) echo "there is no such workload: $workload" >&2 && exit 2 ;;
esac

container=ouroblob-perf-warp-$$
trap 'docker rm --force "$container" > /dev/null 2>&1 || true' EXIT
name=$workload-$size-$concurrency
# When a server can't keep up, the last requests may take forever
timeout "${PERF_TIMEOUT:-3m}" docker run --rm --name "$container" --network host --user "$(id -u):$(id -g)" \
    --volume "$dir:/results" --env WARP_HOST --env WARP_TLS --env WARP_REGION \
    --env WARP_ACCESS_KEY --env WARP_SECRET_KEY --env WARP_SESSION_TOKEN "$image" \
    "$kind" --no-color --bucket "$PERF_BUCKET" --concurrent "$concurrency" \
    --duration "${PERF_DURATION:-10s}" --full --benchdata "/results/$name" "${args[@]}" \
    > "$dir/$name.log" 2>&1 || { tail -n 20 "$dir/$name.log" >&2; exit 1; }
zstd -dcq "$dir/$name.csv.zst" | awk -f "$here/measure.awk" -v workload="$workload" |
    while read -r line; do printf '%s\t%s\t%s\t%s\n' "$workload" "$size" "$concurrency" "$line"; done
