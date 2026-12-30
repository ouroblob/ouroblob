#!/usr/bin/env bash
# Measures how fast the disk under a directory adds data to files, each write followed by
# a sync: nothing that has to keep its data can be faster. Prints a line as workload.sh
# does. The percentiles are those of the syncs alone. It needs `fio` and `jq`.
# Usage: disk.sh SIZE CONCURRENCY DIRECTORY
set -euo pipefail

size=$1 concurrency=$2 dir=$3
mkdir "$dir/disk"
trap 'rm -rf "$dir/disk"' EXIT
fio --name=sync --directory="$dir/disk" --rw=write --bs="${size%iB}" --numjobs="$concurrency" \
    --size=$((8192 / concurrency))M --fallocate=none --ioengine=psync --fdatasync=1 --time_based \
    --runtime="${PERF_DURATION:-10s}" --group_reporting --output-format=json |
    jq -r --arg size "$size" --arg many "$concurrency" '.jobs[0]
        | (.sync.lat_ns.percentile | [."50.000000", ."90.000000", ."99.000000"] | map(. / 1e6)) as $sync
        | ["sync", $size, $many, "WRITE", .write.iops, .write.bw_bytes / 1048576] + $sync
        + ["-", "-", "-", .error, .write.total_ios] | @tsv'
