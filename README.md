<p align="center">
  <img src="assets/logo.svg" width="160" alt="ouroblob logo">
</p>

<h1 align="center">ouroblob</h1>

<p align="center">A distributed object store for objects of any size.</p>

<p align="center">
  <a href="https://github.com/ouroblob/ouroblob/actions/workflows/ci.yml"><img src="https://github.com/ouroblob/ouroblob/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/ouroblob/ouroblob/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

The name joins *ouroboros*, the snake that eats its own tail and an old symbol of infinity, with *blob*.

## Status

Early development. It runs on Linux only. Version 0.1.0 stores objects on the disks of several nodes, keeps its state in [Oxia](https://github.com/oxia-db/oxia), and speaks S3.

## Try it

You need [Rust](https://rustup.rs), and Docker for Oxia:

```sh
docker run -d --name oxia -p 6648:6648 oxia/oxia:0.18.0 oxia standalone
cargo build --release -p ouroblob-cli
```

Make a few folders that stand for disks, and the config of the node:

```sh
mkdir -p ~/ouroblob/disk1 ~/ouroblob/disk2
cat > node.toml <<EOF
id = 1                   # no other node may have the same
dir = "$HOME/ouroblob"   # has a folder for each disk
allow_unmounted = true   # only to try it: without this, a disk must be mounted there

[oxia]
address = "localhost:6648"
namespace = "default"    # the only one of a standalone Oxia
EOF
```

You can add more folders later, also while the node runs. Each gets a UUID of its own in the file `shelf.uuid`, by which it is known, so don't copy one. `/tmp` is often in memory, and then it doesn't work.

Then start the node, and stop it with Ctrl-C:

```sh
target/release/ouroblob node node.toml
```

To start over, delete both the folder and Oxia. If only one of them is gone, the node can refuse the disk:

```sh
rm -r ~/ouroblob
docker rm -f oxia
```

## Run it on real disks

Mount each disk, with ext4 or XFS, in a folder of its own, such as `/ouroblob/disk1` and `/ouroblob/disk2`. Set `dir = "/ouroblob"`, and leave out `allow_unmounted`. The node finds the disks by itself, also those that are mounted later. A disk is known by the UUID of its file system, so it may move to another folder. To move it to another node, stop the node that has it first. A running node also keeps its disks busy, so `umount` works only once it has stopped.

Each disk must be in one machine, or attached to one at a time. Network file systems, such as NFS, are not supported: two nodes could write to the same folder there. Never use a copy of a disk, such as a snapshot or a cloned VM, in the same cluster as the original: both would be the same shelf.

A node serves the clients that write and read chunks if its config has an address to listen on:

```toml
[server]
listen = "0.0.0.0:7000"
advertise = "node-1:7000"             # what clients connect to: the name of the machine if left out
slots = 4                             # threads that serve them: one for each core if left out
internal_listen = "0.0.0.0:7001"      # for other nodes, which move volumes: keep users away from it
internal_advertise = "node-1:7001"    # what they connect to: the name of the machine if left out
sync = false                          # whether each chunk is on disk before it is confirmed
```

Without `sync`, a node confirms a chunk once the system has it, and puts all of them on the disk every 5 seconds. A node that crashes loses nothing then, but a machine that loses its power can lose what it has confirmed in the last seconds: about 5, and the time that the disk takes for it. The other copies still have that, so it is only lost if their machines lose power at the same time, too.

In a container, pass the folder with `-v /ouroblob:/ouroblob:rslave`, so that the node sees disks that are mounted later.

Oxia knows which disk is which shelf. If its data is lost, so are the shelves: keep it on a disk of its own, not inside a container.

## Use it with S3

A gateway speaks S3, and stores the objects on the nodes. Each part of an object has three copies on different nodes, so there must be three nodes that serve clients. When one of them is away, the others are enough. To try it on one machine, with the Oxia from above:

```sh
for id in 1 2 3; do
mkdir -p ~/ouroblob/node$id/disk1
cat > node$id.toml <<EOF
id = $id
dir = "$HOME/ouroblob/node$id"
allow_unmounted = true
server.listen = "127.0.0.1:700$id"
oxia = { address = "localhost:6648", namespace = "default" }
EOF
target/release/ouroblob node node$id.toml &
done

cat > gateway.toml <<EOF
oxia = { address = "localhost:6648", namespace = "default" }

[gateway]
listen = "127.0.0.1:9000"
# domain = "s3.example.com"    # its subdomains are the buckets then, not only the paths
# region = "us-east-1"         # what clients are told: the one that they ask for if left out
# threads = 4                  # one for each core if left out
# max_connections = 4096
# buffer_mib = 1024            # for what is read ahead or not stored yet: a quarter of the memory if left out

[[gateway.keys]]               # there can be more
access_key = "me"
secret_key = "\${SECRET_KEY}"   # a variable of the environment
EOF
SECRET_KEY=secret target/release/ouroblob gateway gateway.toml
```

Any client of S3 only needs the address and the keys:

```sh
export AWS_ENDPOINT_URL=http://127.0.0.1:9000 AWS_ACCESS_KEY_ID=me AWS_SECRET_ACCESS_KEY=secret
aws s3 mb s3://bucket
aws s3 cp README.md s3://bucket
```

There can be many gateways, as they keep nothing themselves. They have no TLS, so put a proxy in front of them. [What works compared to S3](crates/ouroblob-gateway/README.md) is a list of its own.

## Free the space of deleted objects

Deleting an object leaves its data on the disks. A compactor frees that space, makes copies that are missing, and puts old data into groups: four volumes with data and two with parity, each on another node, from which any two lost ones are restored. That takes half as much space as three copies. With fewer than six nodes, there are only copies. A bucket with four or more copies loses some protection: in a group its data survives the loss of two disks, and not of three or more.

```sh
cat > compactor.toml <<EOF
# interval = "10m"        # how often it looks
# min_age = "24h"         # data must be so old before it is moved or deleted: never less
# delete_delay = "1h"     # and unused for so long
# max_used = 0.5          # volumes of which less is used are emptied
# max_rate = 100          # how many MiB it reads in a second
# repair_after = "1h"     # a disk must be away for so long before its data is restored
# check_interval = "30d"  # how often it reads all old data to find what is damaged

[oxia]
address = "localhost:6648"
namespace = "default"
EOF
target/release/ouroblob compactor compactor.toml
```

It reaches the nodes at their `internal_listen`. Several can run, and one of them works. A deleted volume stays in the folder `trash` of its disk for one more day.

The clocks of the nodes and of the compactor must be right, up to some hours. Of Oxia, use no backup that is older than the data: what it doesn't know is deleted.

## Install it on Kubernetes

You need Helm, and Kubernetes 1.30 or later. There is no published image yet, so build one and bring it to your cluster. With [kind](https://kind.sigs.k8s.io), also the volumes are directories of one disk, which the nodes must be told to take:

```sh
just image ouroblob:0.1.0
kind load docker-image ouroblob:0.1.0
helm install ouroblob charts/ouroblob --set node.allowUnmounted=true
```

On a real cluster, each volume is a disk with a file system of its own, and nodes run on different machines if there are enough. `image.repository` says where the image is, and `node.disks`, `node.diskSize` and `node.storageClass` what volumes each node gets. The chart also runs two gateways, which speak S3, and a compactor, which frees the space of deleted objects and repairs copies. After the install, Helm prints how to reach S3 and where the keys are. The space of a deleted object comes back later: what it was stored with must be at least a day old, and unused for an hour.

The chart starts a small Oxia of its own, which is only good to try it out: `oxia.address` and `oxia.namespace` name another one. All values are in [values.yaml](charts/ouroblob/values.yaml).

Who reaches port 7001 of a node can delete its data. The chart has a `NetworkPolicy` that lets only the pods of the release in, but not every network of Kubernetes enforces those: check that yours does.

`helm uninstall` keeps the volumes, both those of the nodes and that of Oxia. They only work together, so delete all of them or none.

## Contributing

You need [Rust](https://rustup.rs), [`just`](https://github.com/casey/just), and Docker for the tests with Oxia. Before you send a change, run:

```sh
just check
```

`just s3-tests` runs the [S3 tests of Ceph](https://github.com/ceph/s3-tests) against a gateway with three nodes. [tests/s3/expected.txt](tests/s3/expected.txt) says which of them don't pass, and why.

The development rules are in [AGENTS.md](AGENTS.md).

## License

[Apache License 2.0](LICENSE)
