---
name: compactor
description: Run the ouroblob compactor, which frees the space of deleted objects and repairs lost or damaged data. Use when space doesn't come back, or to tune repairs.
---

# The compactor

> **This is for 0.2.0, which isn't published yet.** For 0.1.0, see [the guides at the tag v0.1.0](https://github.com/ouroblob/ouroblob/tree/v0.1.0/skills).

Deleting an object leaves its data on the disks. A compactor

- frees that space,
- deletes objects and uploads that are too old by the lifecycle rules of their bucket,
- makes copies that are missing or damaged, which it looks for [once a day](../daily-check/SKILL.md),
- puts old data into groups: four volumes with data and two with parity, each on another node, from which any two lost ones are restored. That takes half as much space as three copies.

With fewer than six nodes, new data stays in three copies. Groups that lack one volume then wait for a node, as they can still lose another one, and copies would take twice the space. `ouroblob status` says how many wait. Those that lack two become copies at once, as far as there is room. If the disks that are left are full, they can't, and then deleting objects frees little: add a node or a disk first. So have at least seven nodes: then all is whole again after one is lost.

If the nodes are in several [zones](../kubernetes/SKILL.md#zones), no zone gets more than two volumes of a group, so that nothing is lost with it. That takes three zones with two nodes each. With fewer, old data stays as three copies, which outlive the loss of a zone but take twice the space of a group. With `zone_safe_groups = false` it goes into groups all the same, spread as evenly as possible, and a lost zone can take it with it. Groups that are there already stay groups. `ouroblob status` says if any of this is so. If a zone is away, new groups wait up to a day for it.

What is placed badly, since a zone was away or the nodes got their zones later, moves after all repairs, at `max_rate`.

```toml
# interval = "10m"        # how often it looks
# min_age = "24h"         # data must be so old before it is moved or deleted: never less
# delete_delay = "1h"     # and unused for so long
# max_used = 0.5          # volumes of which less is used are emptied
# zone_safe_groups = true  # keep copies where a lost zone would destroy their group
# max_difference = 0.1    # a disk can be 10 points fuller than the emptiest one until data moves
# max_rate = 100          # how many MiB it reads from each node in a second, and writes to it
# repair_rate = 400       # the same while it repairs what was lost
# max_memory = 1024       # how many MiB of memory it takes for the data that it moves
# repair_after = "1h"     # a disk must be away for so long before its data is restored
# check_interval = "30d"  # how often it reads all old data to find what is damaged

[oxia]
address = "oxia:6648"
namespace = "default"

[cluster]
secret = "${CLUSTER_SECRET}"   # the one that the nodes have
```

```sh
ouroblob compactor compactor.toml
```

It must reach both ports of the nodes, `listen` and `internal_listen`. Several can run, and one of them works.

## When the space comes back

After about two days: data must be `min_age` old and unused for `delete_delay`, and a deleted volume stays in the folder `trash` of its disk for one more day.

Not all of it comes back then: a volume of which half or more is still used stays as it is. So up to half of each volume can stay occupied by deleted data, until more of it is deleted. A lower `max_used` moves less data, and a higher one frees more.

## New disks and nodes

New data goes to disks and nodes in proportion to their free space, so new ones get more of it. If a disk is more than 10 points fuller than the emptiest one, `max_difference`, the compactor also moves old data from the fullest disks to the emptiest: after all repairs, at `max_rate`, and never back and forth. What counts is the part of a disk that objects use, as deleted space comes back only days later.

Data moves once it is `min_age` old. A group is written anew as a whole, also if only one of its volumes goes to a new disk. So with one or two new nodes in a large cluster, each TB that they get can cost up to 8 TB of reads and 6 TB of writes. `max_difference = 1` turns it off.

## How fast a lost disk is repaired

All other nodes help at the same time, each with up to `repair_rate`. While something is repaired, all other work waits.

All data goes through the machine of the compactor, so its network is the limit in most clusters. For each TB that the disk had, it receives and sends about

- 1 TB if the data was there as copies,
- 11 TB received and 6 TB sent if it was in groups, as these are written anew as a whole.

A disk with 10 TB of copies is back after about 3 hours with a network of 10 Gbit/s, and with 10 TB in groups after about a day, or 11 hours with 25 Gbit/s. Run the compactor where the network is fastest.

`max_memory` says how much is done at the same time: a quarter of it is for copies of up to 8 MiB, and each group takes up to 180 MiB of the rest. At least one of each is always there. With more than the default of 1 GiB, more groups are made at once.

## When old objects go away

It looks for them about once an hour, so they are gone soon after the end of the day (UTC) on which they are due. The space comes back after that, as above. Before it deletes anything, and while it goes on, it asks Oxia and all nodes what time it is. If a clock is more than 5 minutes off, or one of them doesn't answer, nothing is deleted, and `ouroblob status` says so. So all nodes need `internal_listen` for that.

## Rules

- **Clocks** of the nodes and of the compactor must be right, up to some minutes: a node with a [secret](../disks/SKILL.md#the-secret-of-the-cluster) refuses others that are more than 5 minutes off. Programs that use the SDK, too: what one writes whose clock is far behind looks old, and lifecycle rules can delete it too early.
- **Suspended machines:** stop gateways and compactors before you suspend their machine or VM for long. What wakes up too late notices that, and the data it was just writing is not used. Only a write that was on its way to Oxia in the very moment of the suspension isn't noticed. It is safe if the pause was shorter than `min_age` less 12 hours, so 12 hours by default, and less the difference between the clocks. After a longer one, that object may have lost its data.
- **Oxia:** what it doesn't know is deleted, unless the compactor notices that [Oxia has lost records](../backup/SKILL.md#oxia-has-lost-records). Go back to an older state of it only [as described](../backup/SKILL.md), with a `delete_delay` that is longer than that state is old.
- **Many copies:** a bucket with four or more copies loses some protection. In a group its data survives the loss of two disks, not of three.
