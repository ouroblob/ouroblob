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
| `cluster.secret` or `cluster.existingSecret` | What the parts of the cluster know each other by. Random if left out. A secret of yours needs both `secret` and `old-secret`, which may be empty |
| `cluster.tlsSecret` | A secret with certificates, to [encrypt what the parts send each other](../disks/SKILL.md#tls) |
| `gateway.tlsSecret` | A secret with a certificate, for HTTPS |
| `gateway.moreKeys` | More keys, which can have [less rights](../s3-gateway/SKILL.md). Each has a secret of its own, with `access-key` and `secret-key` |
| `archive.*` | A bucket for [old objects](../archive/SKILL.md) |
| `oxia.address`, `oxia.namespace` | An Oxia of yours. The chart starts a small one otherwise, only to try it out |
| `oxia.usersNamespace`, `oxia.openPort` | For [programs that use keys](#programs-that-use-keys) instead of S3 |
| `oxia.tokenSecret`, `oxia.tlsSecret` | Secrets with a `token` and with a `ca.crt`, for [an Oxia that protects itself](../disks/SKILL.md#oxia). With `oxia.clientCertificate`, the second also has a `tls.crt` and `tls.key` |
| `oxia.size` | The volume of that small one. If it [gets full](../disks/SKILL.md#when-disks-are-full), nothing works any more: 1 GiB for each million objects, and at least 5 GiB more |

All of them are in [values.yaml](../../charts/ouroblob/values.yaml). The chart runs three nodes, two gateways and a [compactor](../compactor/SKILL.md).

## Programs that use keys

Programs with the crate `ouroblob` need [a second namespace in Oxia](../key-value/SKILL.md). In an Oxia of yours, add one to the config of its coordinator, with `keySorting: natural`. The Oxia of the chart makes one with

```sh
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob -f my-values.yaml \
  --set oxia.usersNamespace=true --set oxia.openPort=true --set node.openDataPort=true
```

- **There is no way back from `oxia.usersNamespace`.** The state of the cluster stays as it is, but Oxia can't open it any more without this value, nor with an older chart. **For a new installation, set it at once** if you may want such programs. On a release that is there already, set it only after [`ouroblob finish-upgrade`](../upgrading/SKILL.md), and take a [snapshot](../backup/SKILL.md) first. S3 stands still for some seconds.
- **Before you restart this Oxia or its machine**, [compare two ids](#when-oxia-has-no-leaders).
- **`openPort` and `openDataPort`** let everybody in who reaches the network of the cluster. This Oxia has no login: whoever connects can also delete the state of the whole cluster. Leave them out if the pods of your programs have the labels of the release.

The state of the cluster is in `default` there, and the keys are in `users`:

```rust
let ouroblob = Ouroblob::builder().cluster("default").namespace("users").connect("ouroblob-oxia.NAMESPACE.svc:6648").await?;
```

## When Oxia has no leaders

**Only with `oxia.usersNamespace: true`**, which is for programs that use keys. This chart runs Oxia 0.18.0 with a coordinator then, which has two faults. After either, S3 and keys fail with 503 or timeouts until somebody helps, although all pods are `Running` or even ready. What is stored stays. An upgrade from 0.3.1 to 0.3.2 doesn't restart Oxia. Without this value, Oxia has no coordinator, and neither can happen.

Compare the two ids first:

```sh
kubectl exec ouroblob-oxia-0 -c oxia -- sh -c 'tail -n 1 /data/cluster-status.yaml; cat /data/db/MANIFEST'
```

**If both ids are the same**, the coordinator may have missed that Oxia was started again, after it had hung for about 10 seconds. Restart the coordinator. In our test, keys could be read again a second later:

```sh
kubectl exec ouroblob-oxia-0 -c coordinator -- kill 1
```

**If the ids differ, or the first is missing**, the coordinator was killed while it wrote its file `cluster-status.yaml`. The log of the container `coordinator` says `unexpected instance id`, or the container crashes again and again. It doesn't help to restart anything, nor to delete the file. Never delete `/data/db/MANIFEST`: the repair needs the id in it.

Everything can still work for a while, until Oxia itself restarts. So compare the ids before you restart Oxia or its machine, and repair the file before that if they differ.

The repair writes the file anew from what is on Oxia's volume. It needs no copy, and stops Oxia for some seconds. It is only for the Oxia of the chart, which has one server: with several, it could lose confirmed writes. If your release has another name than `ouroblob`, the name `ouroblob-oxia` is another one everywhere here.

<details><summary>The commands of the repair</summary>

```sh
kubectl scale statefulset/ouroblob-oxia --replicas=0
kubectl wait --for=delete pod/ouroblob-oxia-0 --timeout=5m
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata: {name: oxia-repair}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext: {runAsNonRoot: true, runAsUser: 65532, runAsGroup: 65532, fsGroup: 65532, seccompProfile: {type: RuntimeDefault}}
  volumes:
    - {name: data, persistentVolumeClaim: {claimName: data-ouroblob-oxia-0}}
    - {name: config, configMap: {name: ouroblob-oxia}}
  containers:
    - name: repair
      image: oxia/oxia:0.18.0
      securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
      volumeMounts: [{name: data, mountPath: /data}, {name: config, mountPath: /config}]
      command:
        - sh
        - -euc
        - |
          stop() { echo "NOT REPAIRED: $1"; exit 1; }
          cd /data
          id=$(sed -n 's/.*"instance_id":"\([0-9a-f-]*\)".*/\1/p' db/MANIFEST)
          public=$(sed -n 's/.*public: "\([^"]*\)".*/\1/p' /config/cluster.yaml)
          shards=$(sed -n 's/.*name: default, initialShardCount: \([0-9]*\).*/\1/p' /config/cluster.yaml)
          [ -n "$id" ] && [ -n "$public" ] && [ -n "$shards" ] || stop "no id, address or number of shards"
          size=$((4294967295 / shards + 1)); term=$(date +%s); next=0
          echo "namespaces:" > repaired.yaml
          for name in default users; do
            all=$(ls db/$name | sed -n 's/^shard-//p' | sort -n)
            [ "$(echo "$all" | wc -l)" = "$shards" ] || stop "$name has other shards than the chart says: $all"
            printf '  %s:\n    replicationFactor: 1\n    shards:\n' $name >> repaired.yaml
            first=$(echo "$all" | head -n 1); i=0
            for shard in $all; do
              [ "$shard" = $((first + i)) ] || stop "a shard of $name is missing: $all"
              min=$((i * size)); max=$((min + size - 1)); i=$((i + 1))
              [ $i -lt "$shards" ] || max=4294967295
              echo "      $shard: {status: 0, term: $term, ensemble: [{name: 'localhost:6649', public: '$public', internal: 'localhost:6649'}], int32HashRange: {min: $min, max: $max}}" >> repaired.yaml
              [ $shard -lt $next ] || next=$((shard + 1))
            done
          done
          printf 'shardIdGenerator: %s\ninstanceId: %s\n' $next $id >> repaired.yaml
          sync
          [ ! -e cluster-status.yaml ] || cp cluster-status.yaml cluster-status.broken
          mv repaired.yaml cluster-status.yaml
          sync
          cat cluster-status.yaml
          echo REPAIRED
EOF
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/oxia-repair --timeout=1m
kubectl logs oxia-repair                              # the last line must be REPAIRED
kubectl delete pod oxia-repair
kubectl scale statefulset/ouroblob-oxia --replicas=1
```

</details>

If it says `NOT REPAIRED`, it has changed nothing. Leave the volume as it is then, and [open an issue](https://github.com/ouroblob/ouroblob/issues). S3 works fully again within a minute after the repair, once all nodes are back.

## Zones

If the machines are in several zones, copies are spread over them, so that no data is lost with a zone. Groups of 4 + 2 volumes need three zones for that, with two nodes in each.

| Kubernetes | How a node knows its zone |
|---|---|
| 1.35 and later | From the label `topology.kubernetes.io/zone` of its machine, by itself |
| 1.33 and 1.34 | The same, if the API server runs with `--feature-gates=PodTopologyLabelsAdmission=true` |
| Older | It doesn't. A policy of the cluster that gives pods the label of their machine works, too |

A pod gets the label only when it is placed: if a machine is labelled later, delete the pod. `node.zone` is the zone of all nodes that have no such label, so set it only if they are all in one.

## io_uring

The nodes are faster with io_uring, but the default seccomp profile of most container runtimes forbids it. The first line of each log says whether the program uses it, and so does the metric `ouroblob_io_uring`. Choose with `seccompProfile`:

| Value | |
|---|---|
| `{type: RuntimeDefault}` | The default. It works everywhere, but mostly without io_uring: a pool of threads reads and writes the files then |
| `{type: Unconfined}` | io_uring works, unless the machine forbids it with the sysctl `kernel.io_uring_disabled`. Nothing limits the system calls of the pods any more, and namespaces with the pod security level `baseline` or `restricted` refuse it |
| `{type: Localhost, localhostProfile: ouroblob/seccomp-io-uring.json}` | io_uring works, everything else is as strict as the default, and `restricted` allows it. But each machine needs the file first |

That file is [seccomp-io-uring.json](../../charts/ouroblob/files/seccomp-io-uring.json): the [default profile of Docker](https://github.com/moby/profiles/tree/main/seccomp) for containers without capabilities, and the three calls of io_uring. Put it in `/var/lib/kubelet/seccomp/ouroblob/` on each machine, as you put other files there, or with the [Security Profiles Operator](https://github.com/kubernetes-sigs/security-profiles-operator). The chart changes nothing on machines.

## Watch it

Each pod shows [metrics](../metrics/SKILL.md) at port 7002, and is ready once it can do its work. With the Prometheus operator, `--set metrics.serviceMonitor.enabled=true` lets Prometheus find them. Add the labels that yours looks for in `metrics.serviceMonitor.labels`. `--set metrics.prometheusRule.enabled=true` adds [alerts](../metrics/SKILL.md#alerts).

The commands that ask for a config work in any pod, such as [`status`](../metrics/SKILL.md), [`check`](../daily-check/SKILL.md) and [`drain`](../disks/SKILL.md#take-a-disk-or-a-node-out-of-service):

```sh
kubectl exec statefulset/ouroblob-node -- ouroblob status /etc/ouroblob/node.toml
```

**The pod `ouroblob-node-0` is node 1**, `ouroblob-node-1` is node 2, and so on: `ouroblob status` has the numbers of the nodes.

## Take a node away

Only the last one can go, as Kubernetes counts them. Groups of old data need six nodes, and copies three. With four nodes, that is `ouroblob-node-3`, or node 4:

```sh
kubectl exec statefulset/ouroblob-node -- ouroblob drain /etc/ouroblob/node.toml node 4
kubectl exec statefulset/ouroblob-node -- ouroblob shelves /etc/ouroblob/node.toml    # until all of its shelves are `drained`: a day or longer
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.3.2 -f my-values.yaml --set node.replicas=3
kubectl exec statefulset/ouroblob-node -- ouroblob forget /etc/ouroblob/node.toml 4   # each of its shelves, by the number of the shelf
kubectl delete pvc disk0-ouroblob-node-3                                              # each of its volumes
```

Set `node.replicas` in your values, too, or the next upgrade brings the node back.

## Certificates

With [cert-manager](https://cert-manager.io) and an issuer of your own, here `ouroblob-ca`, for a release `ouroblob` in the namespace `default`:

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: ouroblob-parts
spec:
  secretName: ouroblob-parts   # cluster.tlsSecret
  issuerRef: {name: ouroblob-ca}
  dnsNames: ["*.ouroblob-node.default.svc"]
  usages: [server auth, client auth]
```

Pods see a new certificate, key or secret a minute or two after it has changed, and need no restart. To begin with `cluster.tlsSecret` while the cluster works, [take three steps](../disks/SKILL.md#tls): `helm upgrade` with `cluster.tlsStep=accept-both`, then with `use`, then without it. Wait for `kubectl rollout status` of the nodes, gateways and the compactor after each.

## An image of your own

To try a change, build the image, and install the chart of the repository with it:

```sh
just image ouroblob:dev
kind load docker-image ouroblob:dev
helm install ouroblob charts/ouroblob --set image.repository=ouroblob,image.tag=dev,node.allowUnmounted=true
```

## Rules

- **The secret of the cluster:** who knows it can delete data. The chart makes one, and keeps it on an upgrade. [How to change it](../disks/SKILL.md#the-secret-of-the-cluster): give both as `cluster.secret` and `cluster.oldSecret`. Tools that render the chart without asking the cluster, such as Argo CD, would make a new one each time: set `cluster.existingSecret` there.
- **Ports 7000 and 7001:** a `NetworkPolicy` lets only the pods of the release reach the nodes. Not every network of Kubernetes enforces those: check that yours does, or use `cluster.tlsSecret`, as [port 7000 has no secret](../disks/SKILL.md#the-secret-of-the-cluster). `node.openDataPort` opens it for programs that use the SDK.
- **Oxia:** [who reaches it can delete everything](../disks/SKILL.md#oxia). A `NetworkPolicy` lets only the pods of the release reach the one of the chart, which has no login. Programs with the SDK that run elsewhere need one of your own. Protect one of your own yourself. `kubectl exec` into a pod of the release to run `ouroblob` commands.
- **Uninstalling** keeps the volumes of the nodes and of Oxia. They only work together: delete all of them or none.
