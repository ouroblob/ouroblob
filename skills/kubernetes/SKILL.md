---
name: kubernetes
description: Install, configure and remove ouroblob on Kubernetes with its Helm chart. Use when deploying to a cluster or to kind.
---

# Kubernetes

You need Helm, and Kubernetes 1.30 or later. The chart and the image are published for each release, for x86-64 and ARM.

## kind

```sh
helm install ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --set node.allowUnmounted=true
```

There the volumes are folders of one disk, which `allowUnmounted` lets the nodes take. Helm prints how to reach S3 and where the keys are.

Helm takes the latest release, or the one that `--version` names.

## A real cluster

| Value | What it sets |
|---|---|
| `image.repository`, `image.tag` | The image, if not `docker.io/ouroblob/ouroblob` in the version of the chart |
| `node.disks`, `node.diskSize`, `node.storageClass` | The volumes of each node, each a disk with a file system of its own |
| `node.sync` | Whether [each write is on disk](../disks/SKILL.md#how-safe-a-write-is) before it is confirmed |
| `oxia.address`, `oxia.namespace` | An Oxia of yours. The chart starts a small one otherwise, only to try it out |

All of them are in [values.yaml](../../charts/ouroblob/values.yaml). The chart runs three nodes, two gateways and a [compactor](../compactor/SKILL.md).

## Watch it

Each pod shows [metrics](../metrics/SKILL.md) at port 7002, and is ready once it can do its work. With the Prometheus operator, `--set metrics.serviceMonitor.enabled=true` lets Prometheus find them. Add the labels that yours looks for in `metrics.serviceMonitor.labels`.

## An image of your own

To try a change, build the image, and install the chart of the repository with it:

```sh
just image ouroblob:dev
kind load docker-image ouroblob:dev
helm install ouroblob charts/ouroblob --set image.repository=ouroblob,image.tag=dev,node.allowUnmounted=true
```

## Rules

- **Port 7001:** who reaches it can delete data. The chart has a `NetworkPolicy` that lets only the pods of the release in, but not every network of Kubernetes enforces those: check that yours does.
- **Uninstalling** keeps the volumes of the nodes and of Oxia. They only work together: delete all of them or none.
