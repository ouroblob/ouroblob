# Performance of ouroblob 0.1.0

Measured on 2026-12-30 with a release build of commit 7f84b7a, through the S3 gateway.

## The machine

- One ARM virtual machine with 18 cores, 39 GiB of memory, Linux 6.18, and one virtual disk with ext4.
- **Everything is on this machine and this disk:** the client, the gateway, three nodes and Oxia. There is no network, and the three copies of the data share one disk. So this says little about a real cluster.
- What the host of the virtual machine does with a sync isn't known, so syncs may be faster than those of a disk.

## What was measured

- **ouroblob:** 3 nodes with 4 slots each, 3 copies, Oxia 0.18.0, one gateway. A write is on the disk before it is confirmed.
- **In memory:** the same gateway with a store in memory, which is lost when it stops: what the gateway itself costs. Large objects don't fit.
- **RustFS 1.1.0:** one server with four directories as disks, of which it can lose two (`EC:2`). It writes twice the size of the data, ouroblob three times. A trace of its system calls showed that it syncs the data and the directories on all four before it confirms a PUT, so the PUTs can be compared.
- The client is `warp` 1.3.1. Each number is the mean of two rounds, with both in brackets for the requests/s; the servers took turns, 5 seconds for each workload.

Three rounds were planned. Another project also used the machine, so each workload waited until 78 % of the CPU time was free and no build ran, and was repeated if a build started. That took so long that the third round was left out, as were objects of 128 KiB.

    PERF_DURATION=5s PERF_ROUNDS=2 just perf disk,cluster,memory,rustfs

ouroblob, the store in memory and the disk ran with a limit of 8 GiB of memory, also for the cache of the system. RustFS had none. Two more runs with and without the limit, 16 requests at once: GET of 16 MiB 596 and 628/s with it, 627 and 578/s without; GET of 1 MiB 7,805 and 7,544/s with it, 8,189 and 7,939/s without; PUT of 16 MiB 28.6 and 35.8/s with it, 29.0 and 42.4/s without. So GETs of 1 MiB may be about 5 % too low here; for the others it is less than the noise.

## Results

Marks: ¹ The rate of one round was calculated again, from the number of requests and the 5 seconds, as the script counted it wrong. The latencies were right. ² One round only: in the other one, RustFS didn't finish within 3 minutes. ³ For 2 seconds with one request at once and 1 second with more, as the memory was full then. ⁴ During 21 to 37 % of one round, a build used the machine too.

### PUT

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms |
|---|--:|---|--:|--:|--:|--:|
| 4 KiB | 1 | ouroblob | 635 (526–744) | 2.49 | 1.47 | 3.47 |
| 4 KiB | 1 | in memory | 11,734 (11,459–12,010) | 46 | 0.08 | 0.32 |
| 4 KiB | 1 | RustFS | 275 (273–278) | 1.08 | 3.15 | 11.2 |
| 4 KiB | 16 | ouroblob | 2,323 (2,200–2,447) | 9.07 | 6.12 | 21.4 |
| 4 KiB | 16 | in memory | 59,440 (57,614–61,266) | 232 | 0.19 | 1.27 |
| 4 KiB | 16 | RustFS | 618 (526–711) | 2.42 | 16.8 | 200 |
| 4 KiB | 64 | ouroblob | 5,800 (5,683–5,918) | 23 | 10.5 | 22.8 |
| 4 KiB | 64 | in memory | 74,846 (68,463–81,229) | 292 | 0.48 | 4.88 |
| 4 KiB | 64 | RustFS | 767 (631–903) | 3.00 | 81.2 | 202 |
| 1 MiB | 1 | ouroblob | 173 (164–182) | 173 | 5.34 | 10.1 |
| 1 MiB | 1 | in memory | 511 (507–515) ³ | 511 | 1.92 | 2.40 |
| 1 MiB | 1 | RustFS | 138 (134–142) ⁴ | 138 | 6.67 | 18.6 |
| 1 MiB | 16 | ouroblob | 439 (432–446) | 439 | 36.3 | 85.7 |
| 1 MiB | 16 | in memory | 4,578 (4,518–4,638) ³ | 4,578 | 2.91 | 8.43 |
| 1 MiB | 16 | RustFS | 239 (197–280) ⁴ | 239 | 61.3 | 293 |
| 1 MiB | 64 | ouroblob | 485 (476–493) | 485 | 130 | 227 |
| 1 MiB | 64 | in memory | 5,095 (5,042–5,147) ³ | 5,095 | 10.8 | 39.4 |
| 1 MiB | 64 | RustFS | 226 (212–239) ⁴ | 226 | 285 | 465 |
| 16 MiB | 1 | ouroblob | 17 (16–17) | 268 | 59.3 | 74.0 |
| 16 MiB | 1 | RustFS | 18 (18–18) | 289 | 52.5 | 193 |
| 16 MiB | 16 | ouroblob | 33 (33–34) | 535 | 447 | 944 |
| 16 MiB | 16 | RustFS | 29 (29–29) | 462 | 506 | 1363 |
| 16 MiB | 64 | ouroblob | 34 (32–37) | 547 | 1670 | 3450 |
| 16 MiB | 64 | RustFS | 27 (27–27) ² | 431 | 2464 | 4648 |
| 128 MiB | 1 | ouroblob | 3.20 (3.10–3.30) | 412 | 313 | 341 |
| 128 MiB | 1 | RustFS | 3.15 (2.60–3.70) ⁴ | 404 | 308 | 469 |
| 128 MiB | 16 | ouroblob | 4.45 (4.30–4.60) | 565 | 3581 | 4768 |
| 128 MiB | 16 | RustFS | 3.50 (3.00–4.00) ⁴ | 447 | 4552 | 4878 |

### GET

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms | First byte p50 / p99 ms |
|---|--:|---|--:|--:|--:|--:|--:|
| 4 KiB | 1 | ouroblob | 4,023 (3,980–4,067) | 16 | 0.24 | 0.45 | 0.24 / 0.44 |
| 4 KiB | 1 | in memory | 10,248 (9,531–10,966) | 40 | 0.09 | 0.23 | 0.09 / 0.22 |
| 4 KiB | 1 | RustFS | 7,189 (5,669–8,710) | 28 | 0.13 | 0.35 | 0.13 / 0.35 |
| 4 KiB | 16 | ouroblob | 24,484 (24,099–24,869) | 96 | 0.61 | 1.47 | 0.60 / 1.45 |
| 4 KiB | 16 | in memory | 93,869 (92,855–94,882) | 367 | 0.12 | 0.83 | 0.11 / 0.77 |
| 4 KiB | 16 | RustFS | 58,557 (52,294–64,820) | 229 | 0.24 | 0.84 | 0.23 / 0.81 |
| 4 KiB | 64 | ouroblob | 53,890 (53,719–54,061) | 211 | 1.04 | 3.55 | 1.01 / 3.34 |
| 4 KiB | 64 | in memory | 124,746 (123,691–125,801) | 487 | 0.29 | 2.91 | 0.23 / 2.53 |
| 4 KiB | 64 | RustFS | 94,113 (81,006–107,219) | 368 | 0.55 | 2.77 | 0.52 / 2.61 |
| 1 MiB | 1 | ouroblob | 1,426 (1,407–1,445) | 1,426 | 0.67 | 1.11 | 0.54 / 0.92 |
| 1 MiB | 1 | in memory | 3,548 (3,417–3,679) | 3,548 | 0.26 | 0.54 | 0.10 / 0.26 |
| 1 MiB | 1 | RustFS | 1,298 (1,290–1,306) | 1,298 | 0.74 | 1.10 | 0.63 / 0.96 |
| 1 MiB | 16 | ouroblob | 7,747 (7,657–7,838) | 7,747 | 1.90 | 4.48 | 1.72 / 4.26 |
| 1 MiB | 16 | in memory | 24,166 (20,784–27,548) | 24,166 | 0.58 | 2.20 | 0.16 / 1.32 |
| 1 MiB | 16 | RustFS | 9,766 (9,733–9,799) | 9,766 | 1.51 | 3.40 | 1.33 / 3.12 |
| 1 MiB | 64 | ouroblob | 8,868 (8,845–8,891) | 8,868 | 6.21 | 21.8 | 5.88 / 21.4 |
| 1 MiB | 64 | in memory | 27,051 (25,143–28,958) | 27,051 | 1.73 | 9.76 | 0.51 / 6.63 |
| 1 MiB | 64 | RustFS | 11,054 (10,994–11,115) | 11,054 | 5.53 | 12.2 | 5.23 / 11.8 |
| 16 MiB | 1 | ouroblob | 162 (150–173) | 2,586 | 6.15 | 8.92 | 1.16 / 1.89 |
| 16 MiB | 1 | RustFS | 100 (94–106) | 1,598 | 8.78 | 22.6 | 2.99 / 16.4 |
| 16 MiB | 16 | ouroblob | 420 (207–633) | 6,722 | 35.5 | 232 | 4.97 / 61.1 |
| 16 MiB | 16 | RustFS | 528 (444–611) | 8,446 | 23.8 | 102 | 9.47 / 79.5 |
| 16 MiB | 64 | ouroblob | 596 (593–599) | 9,536 | 100 | 246 | 14.6 / 69.2 |
| 16 MiB | 64 | RustFS | 234 (201–267) | 3,741 | 242 | 781 | 92.7 / 542 |

### GET of 64 KiB somewhere in an object of 16 MiB

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms | First byte p50 / p99 ms |
|---|--:|---|--:|--:|--:|--:|--:|
| 16 MiB | 1 | ouroblob | 2,710 (1,902–3,519) | 169 | 0.39 | 0.71 | 0.38 / 0.69 |
| 16 MiB | 1 | RustFS | 1,081 (853–1,309) ¹ | 68 | 0.85 | 2.23 | 0.83 / 2.22 |
| 16 MiB | 16 | ouroblob | 20,623 (18,628–22,618) | 1,289 | 0.72 | 2.01 | 0.70 / 1.97 |
| 16 MiB | 16 | RustFS | 9,572 (7,877–11,268) | 598 | 1.51 | 5.41 | 1.49 / 5.39 |
| 16 MiB | 64 | ouroblob | 32,046 (28,977–35,116) | 2,003 | 1.78 | 6.20 | 1.73 / 5.83 |
| 16 MiB | 64 | RustFS | 10,357 (8,596–12,117) | 647 | 5.81 | 20.7 | 5.78 / 20.9 |

### STAT

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms |
|---|--:|---|--:|--:|--:|--:|
| 4 KiB | 1 | ouroblob | 5,891 (5,431–6,350) | – | 0.16 | 0.36 |
| 4 KiB | 1 | in memory | 14,276 (12,169–16,382) | – | 0.07 | 0.15 |
| 4 KiB | 1 | RustFS | 10,796 (10,737–10,855) | – | 0.09 | 0.21 |
| 4 KiB | 16 | ouroblob | 35,352 (34,670–36,034) | – | 0.42 | 1.14 |
| 4 KiB | 16 | in memory | 88,057 (86,818–89,296) | – | 0.12 | 1.13 |
| 4 KiB | 16 | RustFS | 71,674 (71,283–72,066) | – | 0.20 | 0.65 |
| 4 KiB | 64 | ouroblob | 91,124 (90,630–91,619) | – | 0.56 | 2.91 |
| 4 KiB | 64 | in memory | 125,683 (86,090–165,276) | – | 0.26 | 4.11 |
| 4 KiB | 64 | RustFS | 128,276 (127,274–129,277) | – | 0.42 | 1.90 |

### DELETE

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms |
|---|--:|---|--:|--:|--:|--:|
| 4 KiB | 1 | ouroblob | 1,755 (1,725–1,785) | – | 0.54 | 1.05 |
| 4 KiB | 1 | in memory | 8,556 (6,236–10,877) | – | 0.11 | 0.44 |
| 4 KiB | 1 | RustFS | 151 (111–192) | – | 6.40 | 15.6 |
| 4 KiB | 16 | ouroblob | 9,466 (9,389–9,543) | – | 1.59 | 3.43 |
| 4 KiB | 16 | in memory | 41,949 (36,996–46,901) | – | 0.29 | 1.48 |
| 4 KiB | 16 | RustFS | 506 (474–537) | – | 28.7 | 110 |
| 4 KiB | 64 | ouroblob | 19,289 (16,621–21,956) | – | 2.95 | 8.51 |
| 4 KiB | 64 | in memory | 63,715 (56,464–70,965) | – | 0.60 | 5.42 |
| 4 KiB | 64 | RustFS | 453 (439–467) | – | 123 | 477 |

### LIST of 200 objects

| Size | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms |
|---|--:|---|--:|--:|--:|--:|
| 4 KiB | 1 | ouroblob | 518 (514–522) | – | 1.85 | 2.59 |
| 4 KiB | 1 | in memory | 642 (640–643) | – | 1.49 | 2.03 |
| 4 KiB | 1 | RustFS | 336 (329–342) ⁴ | – | 2.94 | 4.28 |
| 4 KiB | 16 | ouroblob | 3,090 (3,058–3,123) | – | 4.99 | 9.66 |
| 4 KiB | 16 | in memory | 3,823 (3,770–3,876) | – | 4.03 | 7.72 |
| 4 KiB | 16 | RustFS | 1,447 (1,414–1,481) ⁴ | – | 10.8 | 21.1 |
| 4 KiB | 64 | ouroblob | 3,705 (3,700–3,710) | – | 15.6 | 47.8 |
| 4 KiB | 64 | in memory | 4,336 (3,727–4,945) | – | 13.2 | 49.4 |
| 4 KiB | 64 | RustFS | 1,591 (1,525–1,657) ⁴ | – | 33.5 | 268 |

### Mixed, 128 KiB: 45 % GET, 30 % STAT, 15 % PUT, 10 % DELETE

| Request | At once | Server | Requests/s | MiB/s | p50 ms | p99 ms | First byte p50 / p99 ms |
|---|--:|---|--:|--:|--:|--:|--:|
| GET | 1 | ouroblob | 790 (724–856) | 99 | 0.33 | 0.69 | 0.31 / 0.67 |
| GET | 1 | in memory | 3,001 (2,259–3,742) | 375 | 0.13 | 0.34 | 0.11 / 0.30 |
| GET | 1 | RustFS | 428 (332–525) ⁴ | 54 | 0.23 | 0.59 | 0.21 / 0.56 |
| GET | 16 | ouroblob | 3,640 (3,588–3,692) | 455 | 0.84 | 2.36 | 0.81 / 2.28 |
| GET | 16 | in memory | 18,324 (14,445–22,202) ¹ | 2,290 | 0.26 | 1.75 | 0.21 / 1.53 |
| GET | 16 | RustFS | 1,261 (1,164–1,357) ⁴ | 158 | 0.30 | 2.21 | 0.28 / 2.15 |
| GET | 64 | ouroblob | 6,062 (5,456–6,668) | 758 | 1.28 | 5.54 | 1.24 / 5.41 |
| GET | 64 | in memory | 24,730 (18,813–30,646) | 3,091 | 0.80 | 5.62 | 0.57 / 4.97 |
| GET | 64 | RustFS | 774 (691–856) ⁴ | 97 | 0.25 | 6.95 | 0.23 / 6.61 |
| PUT | 1 | ouroblob | 262 (240–284) | 33 | 1.88 | 5.18 | – |
| PUT | 1 | in memory | 1,001 (754–1,247) | 125 | 0.38 | 0.83 | – |
| PUT | 1 | RustFS | 143 (110–176) ⁴ | 18 | 2.34 | 7.11 | – |
| PUT | 16 | ouroblob | 1,213 (1,195–1,230) | 152 | 7.73 | 16.5 | – |
| PUT | 16 | in memory | 6,108 (4,814–7,402) ¹ | 764 | 0.69 | 2.71 | – |
| PUT | 16 | RustFS | 419 (387–452) ⁴ | 52 | 15.1 | 62.9 | – |
| PUT | 64 | ouroblob | 2,014 (1,807–2,220) | 252 | 21.5 | 48.4 | – |
| PUT | 64 | in memory | 8,243 (6,271–10,216) | 1,030 | 1.52 | 7.62 | – |
| PUT | 64 | RustFS | 254 (229–280) ⁴ | 32 | 115 | 278 | – |


## The disk itself

`fio` adds to files and syncs after each write. The latency is that of the sync alone.

| Size | At once | Writes/s | MiB/s | p50 ms | p99 ms |
|---|--:|--:|--:|--:|--:|
| 4 KiB | 1 | 3,772 (3,338–4,207) | 15 | 0.23 | 0.79 |
| 4 KiB | 16 | 13,311 (11,815–14,808) | 52 | 1.07 | 3.49 |
| 4 KiB | 64 | 14,246 (11,400–17,091) | 56 | 3.73 | 19.0 |
| 128 KiB | 1 | 2,321 (2,123–2,519) | 290 | 0.26 | 3.82 |
| 128 KiB | 16 | 6,362 (6,314–6,409) | 795 | 1.64 | 7.98 |
| 128 KiB | 64 | 7,313 (6,877–7,748) | 914 | 7.50 | 22.8 |
| 1 MiB | 1 | 806 (775–836) | 806 | 0.68 | 5.31 |
| 1 MiB | 16 | 1,478 (1,405–1,550) | 1,478 | 8.65 | 31.0 |
| 1 MiB | 64 | 1,981 (1,658–2,304) | 1,981 | 25.2 | 137 |
| 16 MiB | 1 | 93 (93–94) | 1,494 | 7.14 | 32.7 |
| 16 MiB | 16 | 149 (125–173) | 2,382 | 90.2 | 304 |
| 16 MiB | 64 | 157 (145–169) | 2,508 | 384 | 797 |

## Amazon S3: published figures, not measured by us

We haven't measured any of these. They are from other machines and over a network, and S3 keeps data in several places, so they can't be compared with the numbers above.

| Figure | Measured on | Source |
|---|---|---|
| About 100–200 ms for small objects and for the first byte of large ones | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html) |
| At least 3,500 writes or 11,000 reads per second for each partitioned prefix | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html) |
| Median often in the tens of milliseconds below 512 KB | A guideline without a setup | [AWS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html) |
| GET: median of about 30 ms, and 20 ms more for each MiB | EC2 | [Durner et al., VLDB 2023](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) |
| First byte: p90 of about 20 ms; about 93 MB/s for each thread | EC2 | [s3-benchmark](https://github.com/dvassallo/s3-benchmark) |
| 500 KB: PUT p50 70 ms, p99 137 ms; GET p50 26 ms, p99 86 ms | EC2, 100 requests one after the other, 2025 | [topicpartition](https://topicpartition.pages.dev/misc/AWS-S3-PUT-latency-benchmark) |
| 1 KB: PUT p50 26 ms, p90 38 ms | A machine at Oracle Cloud, by a competitor | [Tigris](https://www.tigrisdata.com/blog/benchmark-small-objects/) |
