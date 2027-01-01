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
| `just values-consistency 600` | The same for programs that use the crate: processes with keys, values and a journal, while nodes, programs and Oxia are killed |
| `just leaders-consistency 600` | The same with three servers of Oxia, whose leaders are killed or stopped. It says how often the client of Oxia has sent a change twice, and how often Oxia needed help: its coordinator can miss that a server was away for a moment, so the test starts it again if nothing can be read for a minute |
| `just random 60` | Random input for all parsers, 60 seconds for each test |
| `just s3-tests` | The [S3 tests of Ceph](https://github.com/ceph/s3-tests), with three nodes. [expected.txt](../../tests/s3/expected.txt) says which don't pass, and why |
| `just upgrade-test OLD` | Replaces an older program, whose path is `OLD`, by this one, part by part and under load. Nothing may be lost, and all answers must be right |
| `just disk-test` | Disks with ext4 and XFS that fail, hang, fill up and are pulled out, below a cluster that clients use. It makes them out of files, with loop devices and device mapper, so it needs root or `sudo` without a password. It removes them at the end. `just disk-test hangs` runs one part of it |
| `just perf` | Measures a cluster with `warp`. [RESULTS.md](../../tests/perf/RESULTS.md) has the last numbers |
| `tests/perf/values.sh` | Measures values and journals through the Rust client: see [below](#performance-of-values-and-journals) |

## Simulated tests

`just sim-test` runs nodes, disks and the network in one process, with faults from a seed. The first seed is a new one each time, and it is printed at the start. `COMPIO_SIM_FIRST_SEED=0` begins at 0. A test that fails prints its seed. This runs it again, with exactly the same faults:

```sh
RUSTFLAGS="--cfg compio_sim" COMPIO_SIM_SEED=7 cargo test -p ouroblob-integration --profile sim name_of_the_test
```

## Performance of values and journals

`tests/perf/values.sh` measures values and journals through the Rust client, without a gateway. **Its numbers only mean something if the run is fair:**

- **Nothing else runs on the machine.** The table shows the load before each run; above 1 or 2, throw it away.
- **Enough memory and disk:** 16 GiB free, so that nothing waits for memory, and 100 GiB on a disk of its own, as all three nodes write there.
- **First compare the program with itself:** give a copy of `measure` as `PERF_BASE`. Both must be about the same. On a busy machine, one was 56 % faster than the other in a short run, and then no other number of it means anything either.
- **Three rounds or more** of 20 seconds (`PERF_ROUNDS`, `PERF_SECONDS`). A difference counts only if the ranges of the two don't overlap, and if it is clearly larger than that of the program with itself.
- **To compare two versions,** build `measure` from the other one, and give its path as `PERF_BASE`. The two take turns then, and change places. Never compare numbers of two days or two machines.
- **To see what `Exchange` brings,** the stream that small values share, use `PERF_STREAMS=1`: every second run does without it, as before 0.3.0. Values of 1 MiB take the same way in both, so any difference there is chance, and that of small values must be clearly larger.
- **On one machine,** clients, nodes and Oxia share the cores, and there is no network. So it shows the CPU for each request and what is slower than before, but not how fast a cluster is.
- **Small puts wait for the disk of Oxia,** which syncs each of them. A slow disk there hides everything that the nodes do. Gets don't have that limit.

## Performance on AWS

`just perf` runs everything on one machine. [tests/perf/kubernetes](../../tests/perf/kubernetes) measures a cluster on EKS with Karpenter, where each pod has a machine of its own, all in one zone. **It costs money until you remove it.** Look at the zone and the machines in `values.yaml`, `warp.yaml` and `fio.yaml` first, and write the manifests:

```sh
tests/perf/kubernetes/render.sh /tmp/perf my-namespace 0.3.2   # the last one is the tag of the image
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

One thing is known, and `just consistency` allows it: if an answer is lost, the client of Oxia sends a write again. If others have replaced and deleted the object since, it comes back while it is still being written. The test names each such write and counts them, and fails if there is more than one, and one more for each 10,000 answers.

Some versions have tags, which must be those of the version that is there, and somebody else replaces them, which must change nothing else. `just consistency` also runs a compactor. Some objects have a tag by which the bucket lets them last a day, and the test makes them three days old in Oxia: the compactor may delete these at any time, but never the version that has just taken the place of one.

`ouroblob-consistency` does the same with a cluster that runs already, while somebody else kills its parts. The environment tells it all:

| Variable | |
|---|---|
| `OUROBLOB_ENDPOINTS` | The addresses of the gateways, with commas. Each must be one gateway, or a name that has the addresses of all, such as that of a headless service, but not a load balancer |
| `OUROBLOB_GATEWAYS` | How many gateways there are, if that isn't the number of endpoints |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The keys |
| `OUROBLOB_TAGS` | `0` gives objects no tags, and the bucket no rules, for a cluster of 0.1.0 or one whose upgrade isn't finished. `ouroblob-day` has it too |
| `OUROBLOB_CONSISTENCY_SECONDS` | How long to go on: 600 |
| `OUROBLOB_CONSISTENCY_CLIENTS`, `_OBJECTS` | How many clients share how many objects: 12 and 6 |
| `OUROBLOB_CONSISTENCY_PATIENCE` | For how many seconds something may be away after a round: 600 |
| `OUROBLOB_CONSISTENCY_REST_SECONDS` | How long to wait between two rounds: 0. Without a rest, it writes some hundred GiB in a day |

## Every night

[nightly.yml](../../.github/workflows/nightly.yml) runs on `main` what takes too long for each commit: `just consistency` and `just values-consistency` for an hour each, `just leaders-consistency` for another one, `just keys-test`, `just ranges-test`, `just aws-test`, `just random` with ten minutes for each test, `just upgrade-test` from the last version, and all simulated tests with 128 seeds. The seeds are other ones each night, and the page of the run shows them. If something fails, it also shows the seed, and for a simulated test the command that runs it again. By hand, as on a branch: `gh workflow run nightly.yml --ref BRANCH`. With `-f tests="NAME NAME"`, it runs only the simulated tests with such names, `-f seeds=` and `-f jobs=` say how many seeds, and `-f disk-test=true` lets real disks fail, too.

## For long, in a cluster

`just tests-image TAG` builds an image with these tests. `tests/cluster/job.sh` prints a job whose pods share the work, and each ends with a line `result: ok` or `result: FAILED`:

```sh
tests/cluster/job.sh sim IMAGE 10 SEEDS=5000 | kubectl apply -f -
tests/cluster/job.sh random IMAGE 4 SECONDS_EACH=3600 | kubectl apply -f -
tests/cluster/job.sh consistency IMAGE 1 RELEASE=ouroblob GATEWAYS=3 OUROBLOB_CONSISTENCY_SECONDS=3600 | kubectl apply -f -
kubectl logs -l app=ouroblob-test-sim --tail 1 --prefix
```

With `sim`, the slowest tests get only a part of the seeds, as [seeds.txt](../../tests/cluster/seeds.txt) says. Every other test gets all of them, a new one too. If you name tests, those get all.

A seed that fails runs again as above, and random input with `OUROBLOB_RANDOM_SEED`.

While `consistency` runs, this kills any one pod of the release every 40 seconds:

```sh
while sleep 40; do
    kubectl get pod -o name -l app.kubernetes.io/instance=ouroblob | shuf -n 1 | xargs kubectl delete --force --wait=false
done
```

## A day under load and faults

`tests/cluster/day.sh` prints all that this needs: a cluster of its own from the chart, clients, and a pod that disturbs the cluster. It takes 26 hours, as the compactor only frees space of data that is a day old. **It costs money until you delete it**: about 12 cores, 25 GiB of memory and 5 volumes of 150 GiB. One command starts it, in a namespace where nothing else has the label below:

```sh
tests/cluster/day.sh my-namespace IMAGE TESTS_IMAGE UPGRADE=NEWER_IMAGE | kubectl apply -n my-namespace -f -
kubectl -n my-namespace logs -f job/ouroblob-day        # the last lines say `result: OK` or `result: FAILED`
```

You need Helm, and the right to make a role in that namespace: the pod may delete pods, run others, and change the number and the image of the nodes there, and nothing elsewhere. Nothing needs rights on the machines. The volumes must be real ones, so that a pod next to a node can use its disk. For a try, `MINUTES=10 SETTLE=0 PAUSE=20 LONGEST=30 TELL=60` is over soon, but doesn't wait until the compactor has looked at all copies. The file says what else can be set.

- **`ouroblob-day-load`** writes small and large objects through all gateways, also in parts, and copies, tags, reads, lists and deletes them. It knows what must be in each and which tags it has, and reads all of them again at the end, byte by byte.
- **`ouroblob-day-consistency`** is the program above, with a rest between rounds.
- **`ouroblob-day`** makes one fault after the other, with pauses. It kills or stops a node, a gateway, the compactor or Oxia, makes a disk slow or full, or drains a node and takes it back, if this version can. After a quarter of the time it adds a node, and after half of it all pods get the image `UPGRADE`. After each, everything must run again in time.

With `ZONES=3` the cluster seems to be in three zones, wherever its machines are: each pod waits for a scheduling gate, until `ouroblob-day` has given it a zone as a label. Then one of the faults is that a zone is lost: all its pods are gone at once, and its nodes come back only after some minutes, up to `LONGEST`. Gateways and compactors start in the other zones meanwhile. There are 6 nodes then, two in each zone, as groups need. Oxia is in no zone, as the chart runs only one.

With `TLS=true`, `day.sh` makes certificates with openssl, and all connections between the parts and those of the clients are encrypted.

With `FROM_CHART=CHART FROM_IMAGE=IMAGE`, it begins with an older version, such as the chart and the image of 0.1.0. After half of the time it goes through the steps of an [upgrade](../upgrading/SKILL.md) with the chart of this folder, and finishes it. The clients use no tags then, which 0.1.0 refuses. The pod may change the secrets, services and config maps of the namespace then, too. That goes with `ZONES`, but not with `TLS`, as a cluster can only begin to encrypt while it is stopped.

It can't disturb the network or make a disk return errors, which needs rights on the machines. The simulated tests do that.

Every hour there is a line with `state:`: how many objects were written and checked, wrong answers, and for each process its memory and open files. If one of these goes up from hour to hour, it leaks. A pod that was killed starts from the beginning. The compactor also says how many chunks had too few copies when it last looked at all.

It has FAILED if an answer was wrong, an object is lost, a program has crashed or had too little memory, something didn't run again, or the compactor doesn't find all copies within 4 hours after the last fault. All reasons are at the end of the log. Look at the pods before you delete everything, also the volumes:

```sh
kubectl -n my-namespace delete job,statefulset,deployment,pod,service,configmap,secret,pdb,networkpolicy,role,rolebinding,serviceaccount,pvc -l app.kubernetes.io/part-of=ouroblob-day
```

The variables of `ouroblob-day` in the image, which `day.sh` takes without `OUROBLOB_`:

| Variable | |
|---|---|
| `OUROBLOB_DAY_CLIENTS` | How many clients there are: 16 |
| `OUROBLOB_DAY_KEEP_MIB` | How much they keep, about: 20480 |
| `OUROBLOB_DAY_KIB_PER_SECOND` | How much they write, about: 1024. The disks must have room for all of it, three times |
| `OUROBLOB_DAY_LARGEST_MIB` | The size of the largest objects: 256 |
| `OUROBLOB_DAY_PAUSE_MS` | How long each waits at most before its next request: 1000 |
| `OUROBLOB_DAY_PATIENCE` | For how many seconds an object may be away at the end: 3600 |
