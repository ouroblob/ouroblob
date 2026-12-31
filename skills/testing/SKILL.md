---
name: testing
description: Check a change to ouroblob with its unit, simulated, S3 and performance tests. Use before sending a change.
---

# Testing

You need [Rust](https://rustup.rs), [`just`](https://github.com/casey/just), and Docker for the tests with Oxia.

| Command | What it does |
|---|---|
| `just check` | What every change must pass: format, lints, tests, simulated tests, docs and the Helm chart |
| `just check 32` | The same with more seeds. CI does this in several jobs, of which each has 4 of the 32 seeds. If a simulated test fails there, the end of the log has the command that runs it again |
| `just aws-test` | Everything that the AWS command line does in the tests |
| `just consistency 600` | Clients of three gateways for 600 seconds, while nodes and gateways are killed and the network fails. All that they are told must be true |
| `just random 60` | Random input for all parsers, 60 seconds for each test |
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

## Consistency

The clients write, read, list and delete the same few objects, with and without conditions and in parts. For each object, there must be an order of all requests in which every answer is right: nothing confirmed is lost, nothing deleted comes back, a read returns one whole version, and of several writes with the same condition only one succeeds. Through one gateway, nothing older than what it has said before is ever read. Through another one, reads may return what was replaced or deleted up to `OUROBLOB_CONSISTENCY_STALENESS_MS` before, 11000 by default, but lists are never late. If the answers can't be true, the test prints all requests for the object.

`ouroblob-consistency` does the same with a cluster that runs already, while somebody else kills its parts. The environment tells it all:

| Variable | |
|---|---|
| `OUROBLOB_ENDPOINTS` | The addresses of the gateways, with commas. Each must be one gateway, or a name that has the addresses of all, such as that of a headless service, but not a load balancer |
| `OUROBLOB_GATEWAYS` | How many gateways there are, if that isn't the number of endpoints |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The keys |
| `OUROBLOB_CONSISTENCY_SECONDS` | How long to go on: 600 |
| `OUROBLOB_CONSISTENCY_CLIENTS`, `_OBJECTS` | How many clients share how many objects: 12 and 6 |
| `OUROBLOB_CONSISTENCY_PATIENCE` | For how many seconds something may be away after a round: 600 |

## Every night

[nightly.yml](../../.github/workflows/nightly.yml) runs on `main` what takes too long for each commit: `just consistency` for an hour, `just aws-test`, `just random` with ten minutes for each test, `just upgrade-test` from the last version, and all simulated tests with 512 seeds. The seeds are other ones each night, and the page of the run shows them. If something fails, it also shows the seed, and for a simulated test the command that runs it again. By hand, as on a branch: `gh workflow run nightly.yml --ref BRANCH`.

## For long, in a cluster

`just tests-image TAG` builds an image with these tests. `tests/cluster/job.sh` prints a job whose pods share the work, and each ends with a line `result: ok` or `result: FAILED`:

```sh
tests/cluster/job.sh sim IMAGE 10 SEEDS=5000 | kubectl apply -f -
tests/cluster/job.sh random IMAGE 4 SECONDS_EACH=3600 | kubectl apply -f -
tests/cluster/job.sh consistency IMAGE 1 RELEASE=ouroblob GATEWAYS=3 OUROBLOB_CONSISTENCY_SECONDS=3600 | kubectl apply -f -
kubectl logs -l app=ouroblob-test-sim --tail 1 --prefix
```

A seed that fails runs again as above, and random input with `OUROBLOB_RANDOM_SEED`.

While `consistency` runs, this kills any one pod of the release every 40 seconds:

```sh
while sleep 40; do
    kubectl get pod -o name -l app.kubernetes.io/instance=ouroblob | shuf -n 1 | xargs kubectl delete --force --wait=false
done
```
