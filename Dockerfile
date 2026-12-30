# syntax=docker/dockerfile:1
# The image of the program `ouroblob`, for the platform of the machine that builds it.

# Not the newest Debian, so that the program also runs outside the image, on systems with
# an older glibc: from 2.34 on, such as Ubuntu 22.04 and RHEL 9
FROM rust:1.100-slim-bookworm AS build
# To build jemalloc
RUN apt-get update && apt-get install -y --no-install-recommends make && rm -rf /var/lib/apt/lists/*
# That of the image, and not the one that rust-toolchain.toml asks for
ENV RUSTUP_TOOLCHAIN=$RUST_VERSION
WORKDIR /src
COPY . .
# Each platform has a cache of its own
ARG TARGETARCH
# How many crates to build at the same time
ARG JOBS=default
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,id=ouroblob-bookworm-$TARGETARCH,sharing=locked <<'SH'
set -e
# ARM servers have memory pages of 4, 16 or 64 KiB. One that is built for the largest
# runs on all of them
if [ "$(uname -m)" = aarch64 ]; then export JEMALLOC_SYS_WITH_LG_PAGE=16; fi
# The files of another checkout can be older than what is in the cache
find crates -type f -exec touch {} +
cargo build --release --locked --package ouroblob-cli --jobs "$JOBS"
cp target/release/ouroblob /ouroblob
SH

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /ouroblob /usr/local/bin/ouroblob
# As a number, so that Kubernetes can tell that it isn't root
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/ouroblob"]
CMD ["--help"]
