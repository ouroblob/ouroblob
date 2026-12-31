---
name: metrics
description: Watch a cluster with ouroblob status, Prometheus metrics and health checks, and know what to alert on. Use when operating ouroblob.
---

# Watch a cluster

> **This is for 0.3.0, which isn't published yet.** For 0.2.0, see [the guides at the tag v0.2.0](https://github.com/ouroblob/ouroblob/tree/v0.2.0/skills).

## At a glance

`ouroblob status <config file>` shows the nodes, their disks, how much space is left, whether data has fewer copies than it should, and what the last daily check has found. It takes the config of any node, gateway or compactor. With `--json` it is for programs.

## Metrics

Nodes, gateways and the compactor show how they are if their config says where:

```toml
[metrics]
listen = "0.0.0.0:7002"
```

| Path | What it says |
|---|---|
| `/metrics` | Metrics for Prometheus |
| `/-/healthy` | `200` as long as the program runs |
| `/-/ready` | `200` once it can do its work, or else `503` and why. A node needs a disk that it can use. It stays ready while Oxia is away |

There is no password: keep the port inside your network.

## Alerts

With the Prometheus operator, the Helm chart brings them. They need its ServiceMonitor. Add the labels that your Prometheus looks for in `metrics.prometheusRule.labels`:

```sh
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.2.0 -f my-values.yaml --set metrics.serviceMonitor.enabled=true,metrics.prometheusRule.enabled=true
```

Each one is something to act on. Look at `ouroblob status` first: it names the disk or the node.

| Alert | Fires | What to do |
|---|---|---|
| `OuroblobDataUnreadable` | after 90 minutes, critical | Data has no good copy that can be read. Bring the disks and nodes back that are away, and don't wipe any disk. The log of the compactor names the objects |
| `OuroblobTooFewCopies` | after 3 hours | No other node has room for the missing copies: add a node or a disk, or bring the one back that is away. Parts of uploads that nobody has finished count, too |
| `OuroblobDiskAway` | after 30 minutes | No node has a disk that may have data. Bring it back, or [drain and forget](../disks/SKILL.md#take-a-disk-or-a-node-out-of-service) it if it is gone for good. After an hour, the compactor copies what was on it |
| `OuroblobDiskFails` | after 15 minutes | A disk had an error, or can't be used. The log of the node says why. It gets nothing new until the node starts again: replace it |
| `OuroblobDisksNearlyFull` | after an hour | Less than 15% of all SSDs or of all hard disks is free. Add some. The space of deleted objects is free [one or two days later](../compactor/SKILL.md#when-the-space-comes-back) |
| `OuroblobCertificateEnds` | after an hour, critical | The certificate of a part has less than 7 days left, and less than a quarter of its time. Put a new one into its secret, or look at what should do that, such as cert-manager. Only that for `oxia` also needs a restart of the part. The logs warn once a day, too |
| `OuroblobOxiaDiskNearlyFull` | after 15 minutes, critical | Less than 30% of the volume of the chart's Oxia is free. Make it larger at once: [nothing works](../disks/SKILL.md#when-disks-are-full) once it is full. It needs the metrics of the kubelet, as most Prometheus have. If you run your own Oxia, watch its disks yourself |
| `OuroblobDamagedCopies` | after 6 hours | The [daily check](../daily-check/SKILL.md) has found bad copies that could not be replaced. If one disk has more each day, replace it |
| `OuroblobCompactorNotRunning` | after 15 minutes | Nobody repairs data or frees space. Look at the pods of the compactor, and whether they reach Oxia |
| `OuroblobCompactorStuck` | after 6 hours | The compactor doesn't get through all data, which it does every hour otherwise. Its log says what keeps it, such as a node that doesn't answer, or too low [rates](../compactor/SKILL.md) |
| `OuroblobZoneNotSafe` | after a day | The loss of one zone would make data unreadable. Add nodes or room in the zones that have the least. The compactor moves data there, slowly. Never fires without zones |

The compactor looks at all copies about once an hour, so its numbers stay that long. They are high for a while after a crash: what the crash may have cut off counts as missing until it is copied again. That is why most alerts wait.

Without the operator, `helm template` shows the rules: `--show-only templates/alerts.yaml --set metrics.prometheusRule.enabled=true`. They expect the labels `namespace` and `job` as the ServiceMonitor sets them.

These have no alert, but are worth a look:

| Metric | |
|---|---|
| `ouroblob_clocks_apart` | 1: the clocks of Oxia, the nodes and the compactor are more than 5 minutes apart, or one of them doesn't answer. No lifecycle rule deletes anything until that is over. The log of the compactor says which it is |
| `ouroblob_clock_ahead_seconds` | More than 300, or less than -300: the clock of the machine of a gateway and that of Oxia are apart. If all gateways are off by the same, that of Oxia is wrong. It is left out while Oxia doesn't answer. From 15 minutes on, it refuses its clients. What it stores has a wrong time, by which [lifecycle rules](../s3-gateway/SKILL.md) delete |
| `ouroblob_chunks_sharing_node`, `ouroblob_groups_sharing_node` | More than 0 for a day: a node has several copies of the same data, as a disk came from another node, and no other node has room for one. Add a node |
| `ouroblob_groups_waiting` | More than 0: so many groups lack a volume, or should leave a disk, and there are too few nodes with room to write them anew. They can still lose a disk. Bring the node back, or add one |
| `ouroblob_records_unread` | More than 0: a record in Oxia is damaged or of a newer version, and nobody looks after its data. The log of the compactor names it |
| `ouroblob_sync_failed_total` | Goes up: chunks may be lost that were confirmed. The disk fails, too |
| `ouroblob_sync_lag_seconds` | More than 30: a disk is too slow, and a power cut can take more than the last seconds. Not used with `sync = true` |
| `ouroblob_exchange_refused_total` | Goes up all the time: the nodes have too little memory for the small requests that come at once. These wait, and get slower. `ouroblob_exchange_most_bytes` says how much a slot has needed |
| `ouroblob_claims_age_seconds` | More than 60: the node can't reach Oxia |
| `ouroblob_check_age_seconds` | More than some days: the daily check doesn't get to its end. With many small objects on hard disks, that is normal |
| `ouroblob_gateway_requests_total{result="failed"}` | Goes up: clients get errors that aren't their fault |
| `ouroblob_io_uring` | 0: files are read and written by a pool of threads, which is slower. See [io_uring](../kubernetes/SKILL.md#io_uring) |

The rest is for finding out why:

- **Gateways:** `ouroblob_gateway_requests_total` and `_seconds` by `kind`, `ouroblob_gateway_bytes_total`, and `ouroblob_cache_reads_total` with its `hit` and `miss`. A request counts until its answer begins.
- **Nodes:** `ouroblob_node_calls_total`, `_seconds` and `ouroblob_node_bytes_total` by `kind`, and `ouroblob_sync_seconds`.
- **The compactor:** what it has done, in `ouroblob_compactor_*_total`, and how long it deletes nothing in the [archive](../archive/SKILL.md) yet, in `ouroblob_archive_waits_seconds`.
- **Certificates:** `ouroblob_certificate_ends_timestamp_seconds` says when that of the `cluster`, of `s3` or for `oxia` ends, in seconds since 1970.
- **All:** `ouroblob_info` has the version, and `process_resident_memory_bytes` and `process_open_fds` say what the process takes. `ouroblob_log_lines_left_out_total` goes up if nobody reads the log fast enough.
