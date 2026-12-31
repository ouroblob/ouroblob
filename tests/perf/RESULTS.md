# Performance of ouroblob 0.1.0

Measured on 2026-12-30 with `warp` 1.3.1, through the S3 gateway: [on AWS](#on-aws), with a machine for each part, and [on one virtual machine](#on-one-virtual-machine), next to RustFS. The two can't be compared with each other.

All of it was measured while 0.1.0 was made. Each part says with which commit, and none of them is exactly the release.

## On AWS

**In short:**

- **Small objects:** up to 18,900 PUTs and 81,000 GETs of 4 KiB per second. With 64 requests at once, half of the PUTs took about 8 ms, and 99 % less than 22 ms.
- **STAT is up to twice as fast in 0.1.0 as in the table below,** as the gateways now remember what Oxia has told them: 63,800, 177,400 and 185,400 per second with 16, 64 and 256 requests at once, measured with the later commit `6a6d093` and a nightly build of Oxia.
- **Large reads** used 97 % of the network of the gateways, about 2,880 MiB/s. They came from memory, not from the disks.
- **Large writes** go on at the speed of one disk, here about 130 MiB/s. For some seconds they were up to five times as fast, as long as they fitted into memory.
- **The disks were small ones:** 125 MB/s and 3,000 operations per second each. With faster disks, the numbers for writes should be different ones.

### The cluster

| Part | Machines |
|---|---|
| 3 nodes, 3 copies of everything | `i7i.2xlarge` each: 8 cores, 64 GiB |
| Oxia 0.18.0, one server with 4 shards | `i7i.2xlarge` |
| 2 gateways | `c7i.2xlarge` each: 8 cores, 16 GiB, up to 12.5 Gbit/s |
| 2 clients with `warp` | `c7i.2xlarge` each |

- All are in one zone, on Kubernetes, with one pod for each machine.
- **The disk** of the nodes and of Oxia is the gp3 volume that the machine starts from, not its fast local NVMe.
- **Each number is one run** of 20 seconds, or 60 where it says so. Small differences mean nothing.
- `warp` tries again when a gateway refuses a request, and then reports no error. So the refusals (503) are counted in the logs of the gateways.

### Requests

Commit `0709cf4`. With `sync = false`, the default, a write is confirmed once the systems of two nodes have it, and it is on their disks within about 5 seconds. With `sync = true`, it is on both disks before that.

| Request | At once | Requests/s, sync off | p50 / p99 ms | Requests/s, sync on | p50 / p99 ms |
|---|--:|--:|--:|--:|--:|
| PUT 4 KiB | 16 | 2,159 | 7.5 / 12.4 | 1,418 | 11.0 / 26.6 |
| | 64 | 7,574 | 8.1 / 21.4 | 4,955 | 12.7 / 25.1 |
| | 256 | 18,854 | 11.7 / 45.7 | 13,939 | 15.9 / 53.6 |
| GET 4 KiB | 16 | 17,162 | 0.91 / 1.5 | 18,844 | 0.81 / 1.3 |
| | 64 | 51,310 | 1.2 / 2.1 | 50,978 | 1.2 / 2.3 |
| | 256 | 81,001 | 3.0 / 7.4 | 79,759 | 3.1 / 7.4 |
| STAT | 16 | 31,921 | 0.49 / 0.89 | 33,536 | 0.45 / 0.88 |
| | 64 | 93,012 | 0.65 / 1.5 | 95,962 | 0.61 / 1.5 |
| | 256 | 165,873 | 1.3 / 4.4 | 163,924 | 1.3 / 4.5 |
| DELETE | 16 | 2,195 | 7.1 / 16.4 | 2,398 | 6.8 / 16.4 |
| | 64 | 7,731 | 7.7 / 21.6 | 7,576 | 7.7 / 29.3 |
| | 256 | 26,433 | 9.0 / 23.1 | 26,269 | 9.0 / 24.2 |
| LIST of 200 objects | 16 | 2,421 | 6.5 / 9.0 | 2,506 | 6.3 / 8.6 |
| | 64 | 3,285 | 18.2 / 43.5 | 3,332 | 18.0 / 42.5 |
| | 256 | 3,238 | 66 / 281 | 3,232 | 67 / 269 |

| Request | At once | MiB/s, sync off | p50 / p99 ms | MiB/s, sync on | p50 / p99 ms |
|---|--:|--:|--:|--:|--:|
| GET 1 MiB | 16 | 2,848 | 5.2 / 12.0 | 2,892 | 5.3 / 10.0 |
| | 64 | 2,866 | 20.3 / 55.2 | 2,865 | 19.6 / 60.2 |
| | 256 | 2,879 | 73 / 298 | 2,885 | 68 / 317 |
| GET 16 MiB | 16 | 2,833 | 84 / 170 | 2,812 | 90 / 184 |
| | 64 | 2,922 | 333 / 764 | 2,892 | 329 / 787 |
| | 256 | 2,897 | 1,306 / 2,755 | 2,896 | 1,247 / 4,128 |
| PUT 1 MiB ¹ | 16 | 623 | 15.4 / 291 | 130 | 131 / 173 |
| | 64 | 697 | 49.7 / 711 | 131 | 493 / 878 |
| | 256 | 539 | 215 / 3,013 | 157 | 1,463 / 3,948 |
| PUT 16 MiB ¹ | 16 | 234 | 221 / 34,207 | 147 | 1,536 / 4,191 |
| | 64 | 213 | 919 / 54,074 | 141 | 5,887 / 20,196 |
| | 256 | 154 ² | 3,983 / 63,987 | 89 | 38,884 / 54,643 |

¹ With sync off, these are from a second run, in which each workload began with nothing left to write to the disks. **Even so, they show the speed of the memory for 20 seconds, and not what the cluster can keep up:** each node had 8 to 10 GiB left to write at the end. In the first run, right after other writes, it was 610, 211 and 164 MiB/s for 1 MiB, and 339, 58 and 133 MiB/s for 16 MiB. The runs with sync on didn't wait either.

² `warp` reported 187 errors. The gateways refused 966 requests here, 48 with 64 at once, and 7 with 16. With sync on, they refused 5 with 64 at once and 452 with 256. [What was done about it](#more-than-the-disks-can-write) is below.

### What limits what

| Requests | Limit | How sure |
|---|---|---|
| Large GETs | The network: two gateways with 12.5 Gbit/s each can send 2,980 MiB/s | Likely |
| Large PUTs | The disks. Each of the three nodes writes everything, so together they are as fast as one | Shown: all three wrote 126 MiB/s without a break |
| Small PUTs and DELETEs | The disk of Oxia: 126 MiB/s with 64 PUTs at once, which is all that it can do | Shown |
| LIST | The clients: `warp` used all cores of its machines, the gateways about a quarter of theirs | Shown with 64 at once |

The disk alone, with `fio`, one run of 10 seconds for each:

| Test | Result |
|---|--:|
| 4 KiB with a sync each, 1 at once | 436/s |
| 4 KiB with a sync each, 16 at once | 2,824/s |
| 1 MiB with a sync each, 16 at once | 130 MiB/s |
| Reads of 4 KiB somewhere, 256 at once | 3,299/s |

### More than the disks can write

Clients can send much more than these disks can write. Before, the memory of the nodes filled up with some 10 GiB, and then no node confirmed anything for up to 27 seconds. The gateways gave up after 10 seconds and refused requests. Now a node takes only as much as its disk can write soon, and lets the others wait for their turn.

Runs of 60 seconds with sync off, which began with nothing left to write. "Before" is commit `8f8766c`, "Now" is `0a949c4`. **0.1.0 does more, which wasn't measured again:** when the memory of a gateway is used up, clients now wait until the third copies are written, too. Before, a gateway left them to the compactor. So large writes under such a load may take longer than here, and more objects have three copies at once.

| PUT | At once | | Before | Now |
|---|--:|---|--:|--:|
| 16 MiB | 64 | Refused requests | 145 | **0** |
| | | p50 / p99 | 0.8 / 53.9 s | 6.9 / 18.1 s |
| | | MiB/s | 198 | 129 |
| 16 MiB | 256 | Refused requests | 774 | **0** |
| | | p50 / p99 | 4.7 / 70.3 s | 26.2 / 45.4 s |
| | | MiB/s | 205 | 134 |
| 1 MiB | 16 | p50 / p99 | 22 / 451 ms ³ | 14 / 1,200 ms |
| | | MiB/s | 303 ³ | 147 |
| 4 KiB | 64 | Requests/s | 7,628 | 7,597 ⁴ |
| | | p50 / p99 | 8.0 / 21.5 ms | 8.0 / 21.3 ms ⁴ |
| All | | Most that a node had left to write | 11.3 GiB | 0.2 GiB ⁴ |

³ From another run of the same commit. ⁴ With an earlier build of the change, as the last run had no small objects.

- **The MiB/s are lower now, but true:** they are what the disks keep up. The rest was only in memory.
- **What it costs:** half of the large PUTs wait longer than before, and with 1 MiB the slowest 1 % took over twice as long.
- Both parts of the change are needed: with the limits for the disks alone, but none for the memory of the nodes, 36 requests were still refused.

### Failures

Clients wrote, read and deleted objects of 1 KiB to 1 MiB for 15 minutes, about 90 changes and 230 reads per second, on commit `6a6d093` with sync off. Next to them ran a second test, which compares all answers with what they may be. The compactor began to repair after 1 minute.

| What was done | What the clients noticed |
|---|---|
| A gateway was killed | The requests on their way to it failed, 64 in all. Some of them waited for 30 seconds, until the client gave up |
| Oxia was killed, and started again | About 25 seconds with almost no answers, 99 refused requests and one that got no answer |
| A node was deleted with its disk | No request failed. The 10,517 copies that were gone were there again after 1.5 minutes |
| Later, without writes, the second node with its disk | All objects could be read. 64,360 copies were made again within 3.5 minutes |
| When that was done, the third one | The same: 52,593 copies within 4 minutes |

**Nothing that was confirmed was lost, and no answer was wrong.** All 52,287 objects were there with the right content, and all 8,036 deleted ones were gone, each time that all were read: also right after the second and the third disk were lost, when none of the disks from the beginning was left. The second test looked at 56,552 answers, of which 56,331 could be checked, and found no mistake.

For 120 requests that failed, nobody knows whether they were done, and both is right. In three of the seven checks, one or two of these objects got no answer, most likely because the test used a connection that the gateway had closed. In the others, they were right.

It was one run, on one cluster. It shows nothing about failures that take longer, or about several at the same time.

## On one virtual machine

Commit `7f84b7a`, next to RustFS 1.1.0. The client, the gateway, three nodes and Oxia share one ARM machine with 18 cores and 39 GiB of memory, and **one virtual disk**. There is no network, so this says little about a real cluster.

- **ouroblob:** 3 copies, `sync = true`, one gateway, Oxia 0.18.0.
- **RustFS:** one server with four directories as disks, of which it can lose two. It writes twice the size of the data, ouroblob three times. It also syncs before it confirms a PUT.
- Each number is the mean of two rounds of 5 seconds, with 64 requests at once. Another project used the machine too, which the script tried to wait for.

| Request | ouroblob, requests/s | p99 ms | RustFS, requests/s | p99 ms |
|---|--:|--:|--:|--:|
| PUT 4 KiB | **5,800** | 22.8 | 767 | 202 |
| PUT 1 MiB | **485** | 227 | 226 ⁵ | 465 |
| PUT 16 MiB | **34** | 3,450 | 27 ⁶ | 4,648 |
| GET 4 KiB | 53,890 | 3.55 | **94,113** | 2.77 |
| GET 1 MiB | 8,868 | 21.8 | **11,054** | 12.2 |
| GET 16 MiB | **596** | 246 | 234 | 781 |
| GET of 64 KiB in 16 MiB | **32,046** | 6.20 | 10,357 | 20.7 |
| STAT | 91,124 | 2.91 | **128,276** | 1.90 |
| DELETE | **19,289** | 8.51 | 453 | 477 |
| LIST of 200 objects | **3,705** | 47.8 | 1,591 ⁵ | 268 |

⁵ During 21 to 37 % of one round, a build used the machine too. ⁶ One round only: in the other one, RustFS didn't finish within 3 minutes.

    PERF_DURATION=5s PERF_ROUNDS=2 just perf disk,cluster,rustfs

## Amazon S3: published figures, not measured by us

They are from other machines and over a network, and S3 keeps data in several places, so they can't be compared with the numbers above.

| Figure | Measured on | Source |
|---|---|---|
| About 100–200 ms for small objects and for the first byte of large ones | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html) |
| At least 3,500 writes or 11,000 reads per second for each partitioned prefix | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html) |
| Median often in the tens of milliseconds below 512 KB | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html) |
| GET: median of about 30 ms, and 20 ms more for each MiB | EC2 | [Durner et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) |
| First byte: p90 of about 20 ms; about 93 MB/s for each thread | EC2 | [s3-benchmark](https://github.com/dvassallo/s3-benchmark) |
| 500 KB: PUT p50 70 ms, p99 137 ms; GET p50 26 ms, p99 86 ms | EC2, 100 requests one after the other, 2025 | [topicpartition](https://topicpartition.pages.dev/misc/AWS-S3-PUT-latency-benchmark) |
| 1 KB: PUT p50 26 ms, p90 38 ms | A machine at Oracle Cloud, by a competitor | [Tigris](https://www.tigrisdata.com/blog/benchmark-small-objects/) |
