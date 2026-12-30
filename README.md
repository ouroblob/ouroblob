<p align="center">
  <img src="assets/logo.svg" width="160" alt="ouroblob logo">
</p>

<h2 align="center">ouroblob</h2>

A distributed object store for objects of any size. It speaks S3.

<p align="center">
  <a href="skills/README.md">Skills</a> | <a href="skills/getting-started/SKILL.md">Getting started</a> | <a href="skills/kubernetes/SKILL.md">Kubernetes</a> | <a href="tests/perf/RESULTS.md">Performance</a> | <a href="https://github.com/ouroblob/ouroblob/releases">Releases</a>
</p>

<p align="center">
  <a href="https://github.com/ouroblob/ouroblob/actions/workflows/ci.yml"><img src="https://github.com/ouroblob/ouroblob/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/ouroblob/ouroblob/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-white.svg" alt="License"></a>
</p>

### Why ouroblob

- **Works with S3 clients**, such as the AWS command line, rclone and the AWS SDKs.
- **Survives lost disks and nodes.** New data has three copies on three nodes. From six nodes on, old data takes half that space, and still survives the loss of any two.
- **Heals itself.** Copies that are missing or damaged are made again, and the space of deleted objects comes back.
- **Runs on plain disks.** Mount a disk, and a running node finds it. The state of the cluster is in [Oxia](https://github.com/oxia-db/oxia).

The name joins *ouroboros*, the snake that eats its own tail, with *blob*. It is in early development, and runs on Linux.

### Try it

With Kubernetes and Helm, here [kind](https://kind.sigs.k8s.io):

```sh
just image ouroblob:0.1.0 && kind load docker-image ouroblob:0.1.0
helm install ouroblob charts/ouroblob --set node.allowUnmounted=true
```

Helm then prints how to reach it with `aws s3`. [Getting started](skills/getting-started/SKILL.md) runs it on one machine without Kubernetes. Each [skill](skills/README.md) is a short guide for one task, for people and for coding agents.

### Contributing

Issues and pull requests are welcome. The development rules are in [AGENTS.md](AGENTS.md), and [testing](skills/testing/SKILL.md) says how to check a change.

### License

[Apache License 2.0](LICENSE)
