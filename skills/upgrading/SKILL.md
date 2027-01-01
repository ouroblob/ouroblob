---
name: upgrading
description: Bring an ouroblob cluster to a newer version while clients use it, go back if something is wrong, and finish the upgrade. Use when replacing 0.2.0 by 0.3.0, on machines or on Kubernetes.
---

# Upgrading from 0.2.0 to 0.3.0

> From 0.1.0, go to 0.2.0 first, with [its guide](https://github.com/ouroblob/ouroblob/blob/v0.2.0/skills/upgrading/SKILL.md).
>
> 0.3.1 and 0.3.2 have the same format as 0.3.0, so this is also the way from 0.2.0 to them. From 0.3.0 or 0.3.1, only step 2 is needed, and you can go back at any time.

Both versions work together, for as long as you need, and you can go back until the last step. Clients only need to ask another gateway when one restarts, as those of S3 do.

## The steps

1. Make sure that the upgrade to 0.2.0 is finished: `ouroblob finish-upgrade` of 0.2.0 says `nothing to do`. Otherwise, no program of 0.3.0 starts.
2. Replace the program and restart **the nodes first, then the compactors, then the gateways**. The configs stay as they are. Take one at a time, and have each node back within an hour: after that, the compactor copies what is on it. Wait until the logs of a node say `opened the shelf` for each disk and `the node runs`, and until a gateway answers `/-/healthy`, before you go on. If a node crashes meanwhile, it is back only after about 15 seconds. Wait for its logs in that case, too: a list of the nodes still has the dead one for some seconds.
3. Look at the logs and at `ouroblob status`, and use the cluster for some days.
4. Stop everything that still runs 0.2.0: also spare compactors, gateways elsewhere, and your own programs that use the SDK. Then, once for the cluster, with the program of 0.3.0:

   ```sh
   ouroblob finish-upgrade /etc/ouroblob/compactor.toml   # any config with [oxia]
   ```

   It must say `the cluster has format 3 now`. If it says that there is nothing to do, it was the old program.

   It can take some seconds. If it says that a compactor still works, stop all of 0.2.0 and run it again. Once it is done, one of 0.2.0 that you have forgotten does no harm: it waits for good.

   **There is no way back after that.** Programs of 0.2.0 don't start any more. The command refuses while a node or the working compactor is older, and names them. It can't see gateways, waiting compactors and programs with the SDK, nor a node that has lost Oxia at that moment.

## What is new

- **`ouroblob s3`** is the new name of `ouroblob gateway`, and `[s3]` that of the section `[gateway]` in its config. The old names go on working. Change them only after step 4, as 0.2.0 doesn't know the new ones.
- **[Values under keys](../key-value/SKILL.md)** for programs in Rust, without S3. They need a second namespace in Oxia. In an Oxia of yours, add it to the config of the coordinator whenever you like.
- **What notices [lost records of Oxia](../backup/SKILL.md#oxia-has-lost-records):** the compactor writes 4096 records of its own within some minutes after step 4, spread evenly, instead of the 1024 of 0.2.0. Until all of them are there, the old ones count. After that they are of no use, and may stay.

## What has to wait

Until step 4 is done, S3 does all that it does in 0.2.0. Only programs with the crate `ouroblob` have to wait: they don't connect, and say that `ouroblob finish-upgrade` is missing.

## Going back

Before step 4, replace the programs by the old ones, one at a time and in any order. All that 0.3.0 has written can be read. The configs need the old names again if you have changed them.

## On Kubernetes

Use the values that you have, in a file. Those below `gateway` are called `s3` now, and the old name goes on working.

```sh
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.3.2 -f my-values.yaml
kubectl rollout status statefulset/ouroblob-node
kubectl rollout status deployment/ouroblob-compactor
kubectl rollout status deployment/ouroblob-gateway
# Some days later. There is no way back
kubectl exec deployment/ouroblob-compactor -- ouroblob finish-upgrade /etc/ouroblob/compactor.toml
```

- **Wait for all three rollouts** before you go on. Otherwise, the last command can run in an old pod, which does nothing.
- It replaces nodes, compactors and gateways at the same time, one pod of each after the other. That works, too. Oxia isn't restarted.
- To go back before the last step, look for the last revision with 0.2.0, and name it: without a number, Helm only goes back by one, which can be 0.3.0 as well. Then wait for the three rollouts again.

  ```sh
  helm history ouroblob
  helm rollback ouroblob REVISION
  ```

- **`oxia.usersNamespace` also has no way back.** It gives the Oxia of the chart a second namespace for [programs that use keys](../kubernetes/SKILL.md#programs-that-use-keys). Oxia can't open its data any more without it, so with it, `helm rollback` to 0.2.0 stops the whole cluster. Set it only after `finish-upgrade`, with another `helm upgrade`.
