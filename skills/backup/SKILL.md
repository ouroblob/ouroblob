---
name: backup
description: Survive the loss of Oxia's data with daily snapshots of its disk, and go back to one step by step. Use when setting up an ouroblob cluster whose objects matter, after Oxia has lost its data or got an older state, or when ouroblob says that Oxia has lost records.
---

# A backup of Oxia

> **This is for 0.3.0, which isn't published yet.** For 0.2.0, see [the guides at the tag v0.2.0](https://github.com/ouroblob/ouroblob/tree/v0.2.0/skills).

Oxia knows which chunks each object has. Without its data, all objects are lost, although their chunks are still on the nodes. So take a snapshot of its disk every day.

A snapshot is only good if the chunks that it knows are still there. The compactor moves data, and deletes the old places an hour after nothing uses them any more. **With this default, objects of an older state are lost**, also those that nobody has changed. So it has to wait for longer than your snapshots are old.

## Set it up

1. Let the compactor wait for two days:

   ```toml
   delete_delay = "48h"
   ```

   On Kubernetes, this is `compactor.deleteDelay` of the chart.
2. Take a snapshot of the disk of Oxia every day, as your cloud, your storage or your file system does it. All of the disk must be from the same moment: a copy of the files while Oxia works isn't good. Keep the last two.
3. Take one more right after [`ouroblob finish-upgrade`](../upgrading/SKILL.md).

A snapshot is a day old at most then, so **you have a day to notice the loss and to go back**. With other times, this must stay true: `delete_delay` is longer than the age of the snapshot when you go back to it.

This takes space: what users write in two days stays three times on the disks after it was packed into groups, and what they delete stays as well.

If old objects are in an [archive](../archive/SKILL.md), its `keep` must be longer than the age of the snapshot, too.

These steps are for one Oxia server. Snapshots of several servers aren't from the same moment, and nobody has tried to go back to them.

## Go back

1. **Stop the compactors first**, and then all gateways, nodes, and programs with the SDK. As long as a compactor runs with a state that is too old or not complete, it deletes data.
2. Put the snapshot in the place of the disk of Oxia, and start Oxia. Keep the broken disk.
3. Start the nodes, and wait until the logs of each say `the node runs`. This takes some seconds longer than usual, as Oxia still has their sessions from before. Then start the gateways.
4. Read some objects that are older than the snapshot. If they can't be read, stop here: the snapshot may be too old. Nothing is deleted yet.
5. Start the compactor, with the same `delete_delay`.
6. If you have run `ouroblob finish-upgrade` since the snapshot, run it again.

## Oxia has lost records

If one of several shards of Oxia comes back empty, all that it had looks deleted. The compactor notices: it keeps 4096 small records with keys that begin with `mark:`, spread evenly over all shards (1024 with `guard:` before `ouroblob finish-upgrade` for 0.3.0). While some of them are missing, **it deletes nothing**, in the archive neither. Its log and `ouroblob status` say `Oxia has lost records`. Clients go on, but don't find what was on that shard, which can be whole buckets.

1. Find out why Oxia has lost it, and don't change anything there yet. If the data of the shard is still on one of its servers, bring that back. The compactor goes on by itself then.
2. Otherwise [go back](#go-back) to a snapshot from before the loss. All has to come from it, not only that shard. The compactor goes on by itself then, too.
3. **Only if there is no snapshot, or you want to keep what is newer:** accept the loss. Copy what you still need out of the cluster first, and then:

   ```sh
   ouroblob accept-loss /etc/ouroblob/compactor.toml   # any config with [oxia]
   ```

   **If a program can't open its namespace any more** and says that the cluster has lost what it knew of it, do this first, with the name of the namespace:

   ```sh
   ouroblob accept-loss /etc/ouroblob/compactor.toml NAMESPACE
   ```

   It makes the namespace known again, with all its values, and accepts nothing else. That works only if the namespace itself has lost nothing. Name only one that this cluster has used.

   **There is no way back after `accept-loss` without a name.** The compactor deletes whatever nothing refers to any more: the data of the lost objects, and all objects of a lost bucket, also those whose own records are still there.

Disks whose records are lost are refused, as after [a loss of everything](#what-is-lost). If Oxia has also lost the last number that a disk got, new disks are refused until you have done one of these steps. After `accept-loss`, their numbers go on 10,000 higher, so that none is used twice.

The guards are written when a compactor of 0.2.0 or newer runs for the first time. They can't show what was lost before that, nor that single records are lost inside of a shard. The namespace with the keys of users has 4096 marks of its own. In both, that is enough for up to 2048 shards of the same size. Before `finish-upgrade` for 0.3.0, a namespace of the cluster with more than about 64 shards can have one without a guard, whose loss isn't noticed.

## What is lost

All that has happened since the snapshot:

- **New objects** are gone. Their chunks stay on the disks for at least `delete_delay` after the compactor has started, but nothing finds them.
- **Objects that were replaced** are the older ones again.
- **Deleted objects** are back.
- **Disks that were added** are refused, as Oxia doesn't know them. The logs of their node say `the cluster doesn't know shelf`. Give them a new file system, and they are used again. New disks can get the same numbers, which does no harm.

## Disks that have left

An older state also needs the disks that were there when the snapshot was taken. If you take disks away, or some are broken and were repaired, their data is on others, but the snapshot doesn't know that. It finds the other copies, and restores what is in groups, as long as no more disks are missing than the cluster survives at once.

So keep a disk that you [take out of service](../disks/SKILL.md#take-a-disk-or-a-node-out-of-service) for `delete_delay`, and don't empty it. If objects can't be read after you went back, put such disks into their nodes again.

## When the compactor restarts

It remembers only in memory since when something is unused. So `delete_delay` begins again with each start.

- After you went back, this is right: nothing is deleted for that time.
- A compactor that restarts more often than every two days never frees space. If the disks fill up, look at how long it has run.
