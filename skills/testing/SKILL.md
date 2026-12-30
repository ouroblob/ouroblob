---
name: testing
description: Check a change to ouroblob with its unit, simulated, S3 and performance tests. Use before sending a change.
---

# Testing

You need [Rust](https://rustup.rs), [`just`](https://github.com/casey/just), and Docker for the tests with Oxia.

| Command | What it does |
|---|---|
| `just check` | What every change must pass: format, lints, tests, simulated tests, docs and the Helm chart |
| `just check 32` | The same with more seeds, as in CI |
| `just aws-test` | Everything that the AWS command line does in the tests |
| `just s3-tests` | The [S3 tests of Ceph](https://github.com/ceph/s3-tests), with three nodes. [expected.txt](../../tests/s3/expected.txt) says which don't pass, and why |
| `just perf` | Measures a cluster with `warp`. [RESULTS.md](../../tests/perf/RESULTS.md) has the last numbers |

## Simulated tests

`just sim-test` runs nodes, disks and the network in one process, with faults from a seed. A test that fails prints its seed. This runs it again, with exactly the same faults:

```sh
RUSTFLAGS="--cfg compio_sim" COMPIO_SIM_SEED=7 cargo test -p ouroblob-integration --profile sim name_of_the_test
```
