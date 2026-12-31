# ouroblob skills

> **This is for 0.2.0, which isn't published yet.** For 0.1.0, see [the guides at the tag v0.1.0](https://github.com/ouroblob/ouroblob/tree/v0.1.0/skills).

Each skill is a folder with a `SKILL.md`: a short guide for one task, readable here on GitHub and loadable by coding agents.

## Run it

| Skill | Use it to |
|---|---|
| [getting-started](getting-started/SKILL.md) | Run a small cluster on one machine, and store a first object |
| [kubernetes](kubernetes/SKILL.md) | Install it with the Helm chart |
| [disks](disks/SKILL.md) | Give a node its disks, move them, and choose how safe a write is |
| [s3-gateway](s3-gateway/SKILL.md) | Configure the gateway, and see what works compared to S3 |
| [key-value](key-value/SKILL.md) | Store and read values of any size from Rust, without S3 |
| [compactor](compactor/SKILL.md) | Free the space of deleted objects, and repair lost data |
| [archive](archive/SKILL.md) | Move old objects to a bucket of another S3 server |
| [backup](backup/SKILL.md) | Go back to a snapshot of Oxia after its data was lost |
| [metrics](metrics/SKILL.md) | See how a cluster is, and what to alert on |
| [upgrading](upgrading/SKILL.md) | Bring a cluster to a newer version while it works |
| [daily-check](daily-check/SKILL.md) | See whether all copies are there, and what was repaired |

## Work on it

| Skill | Use it to |
|---|---|
| [testing](testing/SKILL.md) | Check a change, run the S3 tests of Ceph, and measure the performance |
| [releasing](releasing/SKILL.md) | Publish a version, as a maintainer |
