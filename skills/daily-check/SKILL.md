---
name: daily-check
description: See with `ouroblob check` whether every copy of the data is on its disk, when each disk was last checked, and what was repaired. Use after trouble with disks, after moving or restoring them, or to watch a cluster.
---

# The daily check

Once a day, the [compactor](../compactor/SKILL.md) tells each node which copies the catalog lists on its disks (shelves), and the node compares them with what is there. Bad copies are replaced by good ones. There is nothing to configure, but a compactor must run.

```sh
ouroblob check node.toml    # any config file that says where Oxia is
```

```
SHELF    BEGUN          COMPARED     SKIPPED   DAMAGED     WRONG   MISSING  REPLACED
1        3h ago          1204331           0         0         0         0         0
2        3h ago          1198240           0         2         0         0         2
3        never
```

It ends with an error if copies are bad and not replaced, so a script can watch it. `ouroblob status` has the sum of it, and so have the [metrics](../metrics/SKILL.md) `ouroblob_check_bad_copies` and `ouroblob_check_age_seconds`.

| Column | Copies that |
|---|---|
| COMPARED | the node has looked at |
| SKIPPED | could not be looked at: the disk was away, its node has failed or has just started, or the volume is being repaired already |
| DAMAGED | have a damaged header, or can't be read |
| WRONG | are other data than the catalog lists, as after a disk was put back to an older state |
| MISSING | aren't there, although the disk works |
| REPLACED | were one of these three, and are good again, or are in a group that is being restored |

## What it does and what it doesn't

- **It reads only the headers of the chunks**, with the checksum of their data, not the data itself. It reads them from the disk, also if the system has them in memory. Damage in the data is found by the full read every 30 days (`check_interval` of the compactor), and whenever a user reads it.
- **It is slow on purpose:** it takes at most a quarter of the time of a disk. A hard disk does about 25 chunks in a second then, or 2 million in a day, so one with many small objects needs several days. BEGUN shows how old the result is. Then the next check begins when this one ends.
- **It never believes a node once.** Before anything changes, the record is read again and the node is asked again. A new copy is made from one whose data has the right checksum, and only then the record changes. If all copies are bad, nothing changes.
- **If the compactor stops,** the next one goes on where it was.

## When something is bad

- **Not replaced:** no good copy could be read, or no other node has room. The log of the compactor says which object it is: `a copy is bad`, and then why it can't be replaced.
- **`a shelf has lost much of its data`** in the log: more than a tenth is missing. Look at the disk and its file system before you trust it with more.
- **SKIPPED grows every day:** a disk or node is away. After `repair_after`, its data is copied from others anyway.
