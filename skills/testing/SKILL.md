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

## Performance on AWS

`just perf` runs everything on one machine. [tests/perf/kubernetes](../../tests/perf/kubernetes) measures a cluster on EKS with Karpenter, where each pod has a machine of its own, all in one zone. **It costs money until you remove it.** Look at the zone and the machines in `values.yaml`, `warp.yaml` and `fio.yaml` first, and write the manifests:

```sh
tests/perf/kubernetes/render.sh /tmp/perf my-namespace 0.1.0   # the last one is the tag of the image
```

`a.yaml` keeps the data on the disks of the machines, `b.yaml` also syncs before each answer, and `c.yaml` keeps it on gp3 volumes. Only one of them can run at a time:

```sh
alias k='kubectl -n my-namespace'
k apply -f /tmp/perf/bench.yaml -l app.kubernetes.io/component=fio    # once: the disks alone
k apply -f /tmp/perf/a.yaml
k apply -f /tmp/perf/bench.yaml -l app.kubernetes.io/component!=fio   # waits for the cluster
k logs -f job/ouroblob-perf-warp                                      # up to an hour
k logs job/ouroblob-perf-warp | sed -n '/^BEGIN/,/^END/p' > a.tsv
```

This removes everything, also the volumes. Do it before the next one too:

```sh
k delete statefulset,deployment,job,pod,service,configmap,secret,pdb,networkpolicy,pvc -l app.kubernetes.io/part-of=ouroblob-perf
```
