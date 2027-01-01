---
name: disks
description: Configure an ouroblob node and its disks, move a disk to another node, take a disk or a node out of service, choose whether writes are synced, and protect the connections between nodes, gateways and compactors with a secret and TLS, and Oxia with TLS and a login. Use when running nodes on real machines.
---

# Nodes and their disks

Mount each disk, with ext4 or XFS, in a folder of its own, such as `/ouroblob/disk1` and `/ouroblob/disk2`. The node finds them by itself, also those that are mounted later.

```toml
id = 1                                # no other node may have the same
zone = "a"                            # copies go to different zones: all are in the same one if left out
dir = "/ouroblob"
# reserve = "5%"                      # what users leave free on each disk, or such as "50GiB"

[oxia]
address = "oxia:6648"
namespace = "default"

[server]
listen = "0.0.0.0:7000"
advertise = "node-1:7000"             # what clients connect to: the name of the machine if left out
internal_listen = "0.0.0.0:7001"      # for compactors, and gateways that restore lost data
internal_advertise = "node-1:7001"
slots = 4                             # threads that serve clients: one for each core if left out
sync = false                          # whether each chunk is on disk before it is confirmed

[cluster]
secret = "${CLUSTER_SECRET}"         # or "${file:/etc/ouroblob/secret}"
```

`${NAME}` in a config is a variable of the environment, or `other` for `${NAME:-other}` if there is none. `${file:/path}` is what a file has in it.

## The secret of the cluster

**Port 7000 has no secret: whoever reaches it can write chunks, and read those whose place and checksum they know, so use [`[cluster.tls]`](#tls), or let only the gateways and compactors reach it, by a firewall or a network policy.**

The secret is for port 7001. Who knows it can delete data. All nodes, gateways and compactors have the same `[cluster]`. Make one of 32 characters or more, with `openssl rand -hex 32`.

It is never sent. Each call to `internal_listen` proves that the caller knows it, and the answer proves that the node does, too. Nobody can use a call twice or change what is in it. Clocks must be right, up to 5 minutes. Without TLS, whoever is between two machines can still read what they send.

Without a secret, a node with `internal_listen` doesn't start. `insecure_internal = true` trusts everybody instead.

- **To change it:** set `secret` to the new one and `old_secret` to the one from before, in one part after the other. Both count. Remove `old_secret` once all have the new one.
- **From a version without one:** data isn't repaired or restored while some parts have no secret. With `insecure_internal = true` beside the secret, for as long as that takes, it is.

## TLS

Without this section, nothing between the parts is encrypted.

```toml
[cluster.tls]                         # the same in nodes, gateways and compactors
ca = "${file:/etc/ouroblob/ca.crt}"   # your own CA: nobody else's certificates count
certificate = "${file:/etc/ouroblob/node.crt}"
key = "${file:/etc/ouroblob/node.key}"
```

Both sides show a certificate, on both ports, so nobody without one of your CA can connect. That of a node has the host or address of `advertise` and `internal_advertise`. All of them must be good for servers and clients (`serverAuth` and `clientAuth`), and can be the same one. It doesn't replace the secret.

To begin with TLS while the cluster works, take three steps. Restart one part after the other for each step, and begin with the next one once all parts have done the last, also programs with the SDK:

1. Add the section with `step = "accept-both"`: nodes let in those with TLS and those without it.
2. Change that to `step = "use"`: all use TLS to connect. Nodes still let in the others, and say so in their logs.
3. Remove `step`: nobody gets in without a certificate any more.

To end with it, go back in the same way. Whoever leaves out a step has parts that can't talk to each other.

## Oxia

**Whoever reaches Oxia can do more than who knows the secret of the cluster.** They can read the names and metadata of all objects and where their data is, change them, or delete everything: then nobody finds the data any more, and the compactor frees its space. The secret and `[cluster.tls]` don't protect it. So:

- **Let only the nodes, gateways, compactors, programs with the SDK and those who run `ouroblob` commands reach it**, by a firewall or a network policy: port 6648, and between the servers of Oxia also their internal and admin ports.
- **Have it ask for a certificate or a token, or both.** Data servers of Oxia can, with `--tls-cert-file`, `--tls-key-file`, `--tls-trusted-ca-file` and `--tls-client-auth`, and with `--auth-provider-name oidc`. `oxia standalone` can't, so only use it where nobody else reaches it.

```toml
[oxia]
address = "oxia:6648"
token = "${file:/etc/ouroblob/oxia-token}"        # a JWT, if Oxia asks for one

[oxia.tls]
ca = "${file:/etc/ouroblob/oxia-ca.crt}"          # left out, the CAs of the system count
certificate = "${file:/etc/ouroblob/oxia.crt}"    # for `--tls-client-auth`, with its key
key = "${file:/etc/ouroblob/oxia.key}"
```

It is the same for all programs and commands. Without TLS, whoever sees the connection can read the token. A new token counts without a restart, but `[oxia.tls]` changes only with one: restart the programs one after the other before a certificate expires. If the certificates don't fit, programs only say that Oxia takes too long to answer.

## Changes without a restart

All programs look at their config every 10 seconds, and at once after a SIGHUP. New secrets, certificates of the cluster and of S3, keys of S3 and the token for [Oxia](#oxia) count from then on. For the CA, first add the new one to the file `ca`, then change the certificates, then remove the old one. If something is wrong, the logs say so, and the program goes on as before, but for this: keys and secrets that you take out of the config no longer count, whatever else is wrong with it. Only if the program can't read them at all do the old ones stay, and the logs have an error each time, so look at them after you have taken one away. A new certificate must be good now, for servers and clients, and of a CA in `ca`: otherwise the last one stays, and the logs say why. The programs don't start with a wrong one either. Everything else in the config needs a restart. So do variables of the environment: use `${file:/path}` for what will change.

Connections that are open stay for up to an hour, or 10 minutes more between the parts, also if their certificate or CA no longer counts. A volume that the compactor is writing or listing may take up to 12 hours, but nothing new begins there. Restart the program to end them at once.

## How safe a write is

An object is written to three nodes, and confirmed once two of them have it. The compactor or the client adds the third.

- **`sync = false`**, the default: a node confirms what the system has in memory, and puts it on the disk every 5 seconds. A node that crashes loses nothing. A machine that loses its power can lose the last seconds, and they are only gone if the machines with the other copies lose their power at the same time. An object counts as stored once two nodes have it, and the third copy comes at the same time or a moment later.
- **`sync = true`**: everything is on the disk before it is confirmed. Small writes are much slower.

## When disks are full

Users can't write to a disk any more once only its `reserve` is free: a twentieth of it, but not more than 20 GiB, if nothing else is set, and never less than 1 GiB. The compactor needs that room: to free the space of deleted objects, it first writes elsewhere what is still used next to them.

Once too few nodes have room, a client gets the status 507 with the code `InsufficientStorage`. S3 clients don't repeat that by themselves, as they do with a 503. Reads and deletes still work. To get room again, delete objects, or add disks or nodes. Space comes back about a day and a half after a delete, as described for the [compactor](../compactor/SKILL.md): what was deleted stays in `trash` for half an hour on a full disk, and not for a day.

If all disks are full down to the last GiB, only volumes that nothing uses are freed. Add a disk then.

**The disk of Oxia must never get full.** Its version 0.18.0 crashes then, and doesn't start again until the disk is larger: no object can be read, and no delete makes room, as Oxia has to write that down. Give each of its servers 1 GiB for each million objects, and room for all that it writes in an hour besides: at least 5 GiB. Objects with long names, much metadata or many MiB need more. Watch it: the Helm chart has an [alert](../metrics/SKILL.md#alerts) for its own Oxia.

## Move a disk

A disk is known by the UUID of its file system, so it may be mounted in another folder. To move it to another node, stop the node that has it first. A running node keeps its disks busy, so `umount` works only once it has stopped.

Move a disk only into a node that is new or has no other disks, or into a machine that takes the place of its old node. Never bring disks of different nodes together in one: both can have a copy of the same object, or a part of the same group. If that node is lost, both are gone at once. The compactor notices it within about an hour, and moves one of them to another node, after all repairs and as fast as `max_rate` allows. `ouroblob status` says how many there are. If no other node has room, they stay.

## When a disk that had errors works again

A node remembers that a disk had an error, until its program ends. `ouroblob status` says `the disk of shelf 5 fails: replace it`, and the disk gets no new data, but what is on it can still be read. If you have looked at the disk and it is fine, restart the node: then it is used again. Nothing is lost if you wait with that.

The same goes for a disk that was pulled out and put back into the same node, if the node had a volume open on it for new data in that moment. If it had none, all that the node had confirmed is on the disk, and it is used again at once. Which of the two it is, `ouroblob status` says.

A disk that only hung for a while needs no restart. Nor does one that goes to another node, as that knows nothing of the errors.

## Take a disk or a node out of service

Each disk is a shelf with a number of its own. These commands need a config file with the `[oxia]` part, such as that of the node:

```sh
ouroblob shelves node.toml           # all shelves: their state, their node and their disk
ouroblob drain node.toml shelf 5     # or `node 2`, for all shelves that node 2 has now
```

All parts of the cluster must have version 0.2.0 or newer, and `ouroblob finish-upgrade` must have run. **Stop every older gateway first:** it could still write to the shelf, and nothing in the cluster can see it.

A drained shelf gets nothing new after about half a minute. What is on it can still be read, and the compactor copies it to other disks, as fast as `repair_rate` allows. It needs room there, and as many other nodes as an object has copies. Its state goes from `draining` to `drained` once nothing needs the disk any more, which takes a day or longer: a slow writer may still be about to finish an object there. Then

1. `ouroblob forget node.toml 5`: the shelf is gone for good, and no node uses its disk again until it has a new file system. Its node lets go of it after some seconds, also while it runs. If a whole node goes, stop it first, and then forget each of its shelves.
2. `umount` the disk, remove its empty folder, which the node would report as a disk that is missing, and take the disk away. Then look at `ouroblob status`: if it says that no node has another shelf, it was the wrong disk. Put that one back.

Tell the disks apart by the UUID of the file system, which `ouroblob shelves` and `lsblk -o NAME,SERIAL,UUID` show. A name such as `sdb` in that list is the one that the disk had when it was new here, and can be that of another disk after a restart.

**A cluster with only six nodes can't lose one for good:** each group of old data has a volume on every one of them. So `drain` refuses to empty a node if fewer than six would be left and there are groups. Add a node first.

`ouroblob undrain node.toml shelf 5` puts a shelf back to use at any time before it is forgotten. Only a running compactor empties a shelf.

If a disk is broken, nothing has to be done. If its node can't use it any more, its data is repaired after `repair_after`. If it is still mounted, and only fails when something is read, the compactor notices that within about an hour, and copies the data once that is still so some minutes later. A disk that only hangs, and never gives an error, is the one case that nobody repairs by itself: `ouroblob status` calls it `failing` until somebody takes it out. Drain it all the same, so that it can be forgotten: that works without the disk, a day after it was seen last.

## Rules

- **One machine at a time.** Each disk is attached to one machine. Network file systems, such as NFS, are not supported: two nodes could write to the same folder.
- **No copies.** Never use a snapshot or a clone of a disk in the same cluster as the original.
- **Containers:** pass the folder with `-v /ouroblob:/ouroblob:rslave`, so that the node sees disks that are mounted later. The program in the image is the user 65532, who must be able to write there: `chown 65532:65532 /ouroblob/disk1` once the disk is mounted.
- **Keep Oxia's data.** Oxia knows which disk is which. If its data is lost, so are the objects. [Take snapshots of its disk](../backup/SKILL.md), and set `delete_delay` of the compactor first: older ones are of no use with the default.

With `allow_unmounted = true` a folder with a name from `disk1` to `disk99` can stand for a disk, to try things out. It gets a UUID in the file `shelf.uuid`: don't copy that.
