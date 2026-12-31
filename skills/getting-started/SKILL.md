---
name: getting-started
description: Run a small ouroblob cluster on one machine and store a first object with an S3 client. Use to try ouroblob without Kubernetes.
---

# Getting started

> **This is for 0.2.0, which isn't published yet.** For 0.1.0, see [the guides at the tag v0.1.0](https://github.com/ouroblob/ouroblob/tree/v0.1.0/skills).

You need Docker for [Oxia](https://github.com/oxia-db/oxia), which keeps the state of the cluster.

## 1. Oxia and the program

```sh
docker run -d --name oxia -p 6648:6648 oxia/oxia:0.18.0 oxia standalone
curl -L https://github.com/ouroblob/ouroblob/releases/latest/download/ouroblob-linux-$(uname -m).tar.gz | tar xz
export PATH=$PWD/ouroblob-linux-$(uname -m):$PATH
```

The program runs on Linux with glibc 2.34 or later, such as Ubuntu 22.04, Debian 12 or RHEL 9. The [release](https://github.com/ouroblob/ouroblob/releases/latest) also has its `SHA256SUMS`.

To build it from the source instead, you need [Rust](https://rustup.rs):

```sh
cargo build --release -p ouroblob-cli
export PATH=$PWD/target/release:$PATH
```

## 2. Three nodes

Each object has copies on three nodes. Here a folder stands for the disk of each:

```sh
export CLUSTER_SECRET=$(openssl rand -hex 32)    # what the parts know each other by
for id in 1 2 3; do
mkdir -p ~/ouroblob/node$id/disk1
cat > node$id.toml <<EOF
id = $id                              # no other node may have the same
dir = "$HOME/ouroblob/node$id"        # has a folder for each disk
allow_unmounted = true                # only to try it: a disk must be mounted there otherwise
server.listen = "127.0.0.1:700$id"
server.internal_listen = "127.0.0.1:701$id"   # for the compactor
cluster.secret = "$CLUSTER_SECRET"
oxia = { address = "localhost:6648", namespace = "default" }
EOF
ouroblob node node$id.toml &
done
```

## 3. A gateway

```sh
cat > gateway.toml <<EOF
oxia = { address = "localhost:6648", namespace = "default" }
cluster.secret = "$CLUSTER_SECRET"

[gateway]
listen = "127.0.0.1:9000"

[[gateway.keys]]
access_key = "me"
secret_key = "secret"
EOF
ouroblob gateway gateway.toml &
```

## 4. An object

```sh
export AWS_ENDPOINT_URL=http://127.0.0.1:9000 AWS_ACCESS_KEY_ID=me AWS_SECRET_ACCESS_KEY=secret
aws s3 mb s3://bucket
aws s3 cp node1.toml s3://bucket
```

## 5. A compactor

It gives the space of deleted objects back, and repairs what is lost:

```sh
cat > compactor.toml <<EOF
oxia = { address = "localhost:6648", namespace = "default" }
cluster.secret = "$CLUSTER_SECRET"
EOF
ouroblob compactor compactor.toml &
ouroblob status compactor.toml    # after some seconds: all disks, and what is wrong
```

## Start over

Stop all programs, and delete both the folders and Oxia. If only one of them is gone, a node can refuse its disk:

```sh
kill $(jobs -p)
rm -r ~/ouroblob
docker rm -f oxia
```

`/tmp` is often in memory, and doesn't work for the folders.

Next: [disks](../disks/SKILL.md) for a real node, [s3-gateway](../s3-gateway/SKILL.md) and the [compactor](../compactor/SKILL.md).
