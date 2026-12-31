# syntax=docker/dockerfile:1
# The tests that run for long in a cluster: see run.sh. `just tests-image` builds it.

FROM rust:1.100-slim-trixie AS build
# Without debug info the image has a tenth of the size. Where a test fails is known all the same
ENV RUSTUP_TOOLCHAIN=$RUST_VERSION CARGO_TERM_COLOR=never CARGO_PROFILE_SIM_DEBUG=false
WORKDIR /src
COPY . .
# How many crates to build at the same time
ARG JOBS=default
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,id=ouroblob-tests-target,sharing=locked <<'SH'
set -eu
# The files of another checkout can be older than what is in the cache
find crates -type f -exec touch {} +

# Builds tests, and copies their programs to a folder
tests() {
    folder=/tests/$1
    shift
    mkdir -p "$folder"
    cargo test --no-run --locked --profile sim --jobs "$JOBS" "$@" 2> /tmp/log || { cat /tmp/log; exit 1; }
    cat /tmp/log
    sed -n 's/^ *Executable .*(\(.*\))$/\1/p' /tmp/log | while read -r program; do
        name=$(basename "$program")
        cp --no-clobber "$program" "$folder/${name%-*}"
    done
}

RUSTFLAGS="--cfg compio_sim" CARGO_TARGET_DIR=target/sim tests sim --tests \
    -p ouroblob-catalog -p ouroblob-compactor -p ouroblob-integration -p ouroblob-meta -p ouroblob-node -p ouroblob-shelf
tests random --lib -p ouroblob-catalog -p ouroblob-gateway -p ouroblob-meta -p ouroblob-shelf
tests random --test service -p ouroblob-server
cargo build --locked --release --jobs "$JOBS" --package ouroblob-test-s3
cp target/release/ouroblob-consistency target/release/ouroblob-day /tests/
SH

FROM debian:trixie-slim
COPY --from=build /tests /tests
COPY tests/cluster/run.sh tests/cluster/seeds.txt tests/cluster/day-faults.sh /tests/
# For what disturbs a cluster from inside: day-faults.sh
COPY --from=registry.k8s.io/kubectl:v1.34.2 /bin/kubectl /usr/local/bin/kubectl
# Where the tests of a node have their disks, also if they were built for a named target
RUN for target in . x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do \
        mkdir -p "/src/target/$target/tmp" && chmod 1777 "/src/target/$target/tmp"; \
    done
USER 65532:65532
ENTRYPOINT ["/tests/run.sh"]
