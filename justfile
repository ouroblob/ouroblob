# Build and test tasks for ouroblob. CI runs these same recipes.

# List the recipes.
default:
    @just --list

# Format the code.
fmt:
    cargo fmt --all

# Check formatting without changing files.
fmt-check:
    cargo fmt --all --check

# Lint with clippy, warnings as errors.
lint:
    cargo clippy --workspace --all-targets -- -D warnings

# Run the tests. Some need Docker.
test *args:
    cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Run the simulated tests over many seeds, each twice to check that it replays.
sim-test seeds="32" *args:
    RUSTFLAGS="--cfg compio_sim" CARGO_TARGET_DIR=target/sim COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=1 \
        cargo test -p ouroblob-catalog -p ouroblob-compactor -p ouroblob-integration -p ouroblob-meta -p ouroblob-node -p ouroblob-shelf --tests --profile sim {{args}}

# Run everything that the AWS command line does in the tests, also on a cluster with a
# gateway. Needs Docker.
aws-test:
    cargo test -p ouroblob-gateway -p ouroblob-cli --test aws --test s3 -- --ignored

# Run the S3 tests of Ceph against a gateway, with its data in `memory` or in a `cluster`.
[positional-arguments]
s3-tests store="memory" *args:
    tests/s3/run.sh "$@"

# Measure the performance of a cluster with a gateway, or of another target of
# tests/perf/run.sh. Needs Docker, gawk, curl and zstd.
[positional-arguments]
perf target="cluster" *workloads:
    tests/perf/run.sh "$@"

# Build the container image.
image tag="ouroblob:dev" *args:
    docker build --tag {{tag}} {{args}} .

# Check the Helm chart, if Helm is there.
chart:
    #!/bin/sh
    set -eu
    if ! command -v helm > /dev/null; then echo "skipped: no helm"; exit; fi
    for values in "" oxia.address=oxia:6648 gateway.enabled=false,compactor.enabled=false \
        compactor.interval=1m,compactor.minAge=48h,compactor.deleteDelay=1h,compactor.repairAfter=1h,compactor.checkInterval=7d,compactor.maxUsed=0,compactor.maxRate=9 \
        gateway.domain=s3.test,gateway.region=a,gateway.threads=2,gateway.maxConnections=9,gateway.bufferMib=9; do
        helm lint --strict --quiet charts/ouroblob --set "$values"
        helm template ouroblob charts/ouroblob --set "$values" > /dev/null
    done

# Everything a change must pass before it lands. CI tries more seeds.
check seeds="8": fmt-check lint chart test doc (sim-test seeds)
