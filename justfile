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

# Run the tests.
test *args:
    cargo test --workspace {{args}}

# Build the API docs, warnings as errors.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps

# Run the simulated tests over many seeds, each twice to check that it replays.
sim-test seeds="32" *args:
    RUSTFLAGS="--cfg compio_sim" CARGO_TARGET_DIR=target/sim COMPIO_SIM_SEEDS={{seeds}} COMPIO_SIM_CHECK_DETERMINISM=1 \
        cargo test -p ouroblob-integration -p ouroblob-meta -p ouroblob-node -p ouroblob-shelf --tests --profile sim {{args}}

# Run the tests that need an Oxia server, in a container of their own.
oxia-test image="oxia/oxia:0.18.0":
    #!/usr/bin/env bash
    set -euo pipefail
    # Built first, so that the server isn't up for longer than it is needed.
    cargo test -p ouroblob -p ouroblob-meta --no-run
    name="ouroblob-oxia-test-$$"
    trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
    # Several shards, so that keys, sessions and the index are spread.
    docker run -d --name "$name" -p 127.0.0.1::6648 {{image}} oxia standalone --shards 4 >/dev/null
    for _ in $(seq 60); do
        docker logs "$name" 2>&1 | grep "Started Grpc server" >/dev/null && break
        sleep 1
    done
    OUROBLOB_TEST_OXIA="$(docker port "$name" 6648/tcp)" \
        cargo test -p ouroblob -p ouroblob-meta oxia:: -- --ignored

# Everything a change must pass before it lands.
check: fmt-check lint test doc sim-test
