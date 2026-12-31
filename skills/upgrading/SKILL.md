---
name: upgrading
description: Bring an ouroblob cluster to a newer version while clients use it, go back if something is wrong, and finish the upgrade. Use when replacing 0.1.0 by 0.2.0, on machines or on Kubernetes.
---

# Upgrading from 0.1.0 to 0.2.0

Both versions work together, for as long as you need, and you can go back until the last step. Clients only need to ask another gateway when one restarts, as those of S3 do.

## The steps

0.2.0 has a [secret of the cluster](../disks/SKILL.md#the-secret-of-the-cluster), which 0.1.0 doesn't know.

1. Give the new configs of all parts the secret, and trust those without it meanwhile:

   ```toml
   [cluster]
   secret = "${file:/etc/ouroblob/secret}"   # the same everywhere, 32 characters or more
   insecure_internal = true                  # only until step 3
   ```

2. Replace the program and the config, and restart **the nodes first, then the compactors, then the gateways**. Take one at a time, and have each node back within an hour: after that, the compactor copies what is on it. Wait until the logs of a node say `opened the shelf` for each disk and `the node runs`, and until a gateway answers `/-/healthy`, before you go on.
3. Once all parts run 0.2.0, remove `insecure_internal` from all configs. The programs need no restart for that, but the chart makes one. Until then, everybody who reaches port 7001 can delete data.
4. Look at the logs and use the cluster for some days.
5. Stop everything that still runs 0.1.0: also spare compactors, gateways elsewhere, and your own programs that use the SDK. Then, once for the cluster:

   ```sh
   ouroblob finish-upgrade /etc/ouroblob/compactor.toml   # any config with [oxia]
   ```

   **There is no way back after that.** Programs of 0.1.0 don't start any more. What they can't read is only written from then on. The command refuses while a node or the working compactor is older, and names them. It can't see gateways, waiting compactors and programs with the SDK, nor a node that has lost Oxia at that moment.

To begin with [TLS between the parts](../disks/SKILL.md#tls), finish the upgrade first, and then take its three steps.

## What has to wait

Until step 5 is done:

- **Uploads in parts with tags** are refused with `NotImplemented`. Other objects can have tags.
- **Lifecycle rules** can be set, but nothing is deleted by them.
- **Copies** that a gateway of 0.1.0 makes of an object with tags have none. Only gateways of 0.2.0 know tags, CORS and lifecycle rules at all, so use these once all gateways are new.

## Going back

Before step 5, replace the programs and configs by the old ones, one at a time and in any order. If you were past step 3, first add `insecure_internal = true` again everywhere. All that 0.2.0 has written can be read.

## On Kubernetes

The chart makes the secret, and Kubernetes replaces the pods. Use the values that you have, in a file:

```sh
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.2.0 -f my-values.yaml --set cluster.insecureInternal=true
kubectl rollout status statefulset/ouroblob-node
kubectl rollout status deployment/ouroblob-compactor
kubectl rollout status deployment/ouroblob-gateway
# When all of them are done. This replaces the pods once more
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.2.0 -f my-values.yaml
kubectl rollout status statefulset/ouroblob-node
kubectl rollout status deployment/ouroblob-compactor
kubectl rollout status deployment/ouroblob-gateway
# Some days later. There is no way back
kubectl exec deployment/ouroblob-compactor -- ouroblob finish-upgrade /etc/ouroblob/compactor.toml
```

- It replaces nodes, compactors and gateways at the same time, one pod of each after the other. That works, too.
- The chart now refuses values with a wrong name or type. `helm template` with your values shows them before the upgrade.
- Only pods of the release reach port 7000 now. For programs with the SDK, set `node.openDataPort`. The same is true for the Oxia of the chart, which can't be opened: such programs need [an Oxia of yours](../kubernetes/SKILL.md#rules).
- To go back before the last step, first set `cluster.insecureInternal=true` again if it isn't. Then look for the last revision with 0.1.0, and name it: without a number, Helm only goes back by one, which can be 0.2.0 as well.

  ```sh
  helm history ouroblob
  helm rollback ouroblob REVISION
  ```
