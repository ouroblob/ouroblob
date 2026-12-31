---
name: metrics
description: Watch a cluster with ouroblob status, Prometheus metrics and health checks, and know what to alert on. Use when operating ouroblob.
---

# Watch a cluster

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

## What to alert on

| Metric | Worth a look |
|---|---|
| `ouroblob_disks_unusable` | More than 0: the log of the node says why |
| `ouroblob_shelf_state{state="failing"}` | 1: the disk had an error, and gets nothing new until the node starts again |
| `ouroblob_io_uring` | 0: files are read and written by a pool of threads, which is slower. See [io_uring](../kubernetes/SKILL.md#io_uring) |
| `ouroblob_shelf_free_bytes` | Close to 1 GiB: the disk is full then |
| `ouroblob_sync_lag_seconds` | More than 30: a disk is too slow, and a power cut can take more than the last seconds. Not used with `sync = true` |
| `ouroblob_sync_failed_total` | Goes up: chunks may be lost that were confirmed |
| `ouroblob_claims_age_seconds` | More than 60: the node can't reach Oxia |
| `ouroblob_chunks_short`, `ouroblob_chunks_not_repaired` | More than 0 for hours: data has too few copies, or can't be read |
| `ouroblob_check_bad_copies` | More than 0: the [daily check](../daily-check/SKILL.md) has found copies that it can't replace |
| `ouroblob_check_age_seconds` | More than some days: the daily check doesn't get to its end. With many small objects on hard disks, that is normal |
| `ouroblob_compactor_at_work` | The sum over all compactors isn't 1: nobody repairs or frees space |
| `ouroblob_copies_checked_age_seconds` | More than some hours: repairs take long |
| `ouroblob_gateway_requests_total{result="failed"}` | Goes up: clients get errors that aren't their fault |

The rest is for finding out why:

- **Gateways:** `ouroblob_gateway_requests_total` and `_seconds` by `kind`, `ouroblob_gateway_bytes_total`, and `ouroblob_cache_reads_total` with its `hit` and `miss`. A request counts until its answer begins.
- **Nodes:** `ouroblob_node_calls_total`, `_seconds` and `ouroblob_node_bytes_total` by `kind`, and `ouroblob_sync_seconds`.
- **The compactor:** what it has done, in `ouroblob_compactor_*_total`.
- **All:** `ouroblob_info` has the version, and `process_resident_memory_bytes` and `process_open_fds` say what the process takes. `ouroblob_log_lines_left_out_total` goes up if nobody reads the log fast enough.
