---
name: compactor
description: Run the ouroblob compactor, which frees the space of deleted objects and repairs lost or damaged data. Use when space doesn't come back, or to tune repairs.
---

# The compactor

Deleting an object leaves its data on the disks. A compactor

- frees that space,
- makes copies that are missing or damaged,
- puts old data into groups: four volumes with data and two with parity, each on another node, from which any two lost ones are restored. That takes half as much space as three copies.

With fewer than six nodes there are only copies.

```toml
# interval = "10m"        # how often it looks
# min_age = "24h"         # data must be so old before it is moved or deleted: never less
# delete_delay = "1h"     # and unused for so long
# max_used = 0.5          # volumes of which less is used are emptied
# max_rate = 100          # how many MiB it reads from each node in a second, and writes to it
# repair_rate = 400       # the same while it repairs what was lost
# repair_after = "1h"     # a disk must be away for so long before its data is restored
# check_interval = "30d"  # how often it reads all old data to find what is damaged

[oxia]
address = "oxia:6648"
namespace = "default"
```

```sh
ouroblob compactor compactor.toml
```

It reaches the nodes at their `internal_listen`. Several can run, and one of them works.

## When the space comes back

After about two days: data must be `min_age` old and unused for `delete_delay`, and a deleted volume stays in the folder `trash` of its disk for one more day.

## Rules

- **Clocks** of the nodes and of the compactor must be right, up to some hours.
- **Suspended machines:** stop gateways and compactors before you suspend their machine or VM for long. What wakes up too late notices that, and the data it was just writing is not used. Only a write that was on its way to Oxia in the very moment of the suspension isn't noticed. It is safe if the pause was shorter than `min_age` less 12 hours, so 12 hours by default, and less the difference between the clocks. After a longer one, that object may have lost its data.
- **Oxia:** never use a backup that is older than the data. What Oxia doesn't know is deleted.
- **Many copies:** a bucket with four or more copies loses some protection. In a group its data survives the loss of two disks, not of three.
