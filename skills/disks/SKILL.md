---
name: disks
description: Configure an ouroblob node and its disks, move a disk to another node, and choose whether writes are synced. Use when running nodes on real machines.
---

# Nodes and their disks

Mount each disk, with ext4 or XFS, in a folder of its own, such as `/ouroblob/disk1` and `/ouroblob/disk2`. The node finds them by itself, also those that are mounted later.

```toml
id = 1                                # no other node may have the same
dir = "/ouroblob"

[oxia]
address = "oxia:6648"
namespace = "default"

[server]
listen = "0.0.0.0:7000"
advertise = "node-1:7000"             # what clients connect to: the name of the machine if left out
internal_listen = "0.0.0.0:7001"      # for other nodes and the compactor
internal_advertise = "node-1:7001"
slots = 4                             # threads that serve clients: one for each core if left out
sync = false                          # whether each chunk is on disk before it is confirmed
```

Whoever reaches the internal address can delete data: keep users away from it.

## How safe a write is

An object is written to three nodes, and confirmed once two of them have it. The compactor or the client adds the third.

- **`sync = false`**, the default: a node confirms what the system has in memory, and puts it on the disk every 5 seconds. A node that crashes loses nothing. A machine that loses its power can lose the last seconds, and they are only gone if the machines with the other copies lose their power at the same time. An object counts as stored once two nodes have it, and the third copy comes at the same time or a moment later.
- **`sync = true`**: everything is on the disk before it is confirmed. Small writes are much slower.

## Move a disk

A disk is known by the UUID of its file system, so it may be mounted in another folder. To move it to another node, stop the node that has it first. A running node keeps its disks busy, so `umount` works only once it has stopped.

Move a disk only into a node that is new or has no other disks, or into a machine that takes the place of its old node. Never bring disks of different nodes together in one: both can have a copy of the same object, or a part of the same group. The copies are on different nodes only when they are written, and nothing notices or repairs it when two of them come to the same node later. If that node is lost then, both are gone at once.

## Rules

- **One machine at a time.** Each disk is attached to one machine. Network file systems, such as NFS, are not supported: two nodes could write to the same folder.
- **No copies.** Never use a snapshot or a clone of a disk in the same cluster as the original.
- **Keep Oxia's data.** Oxia knows which disk is which. If its data is lost, so are the objects. Never use a backup of it that is older than the data.
- **Containers:** pass the folder with `-v /ouroblob:/ouroblob:rslave`, so that the node sees disks that are mounted later.

With `allow_unmounted = true` a folder with a name from `disk1` to `disk99` can stand for a disk, to try things out. It gets a UUID in the file `shelf.uuid`: don't copy that.
