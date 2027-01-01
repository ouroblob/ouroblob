---
name: releasing
description: Publish a version of ouroblob - its image, Helm chart and programs. Use as a maintainer, to make a release or to repair one.
---

# Releasing

A tag `v*` starts the [workflow](../../.github/workflows/release.yml) that publishes everything of a version:

| What | Where |
|---|---|
| The image, for x86-64 and ARM | `docker.io/ouroblob/ouroblob:<version>` |
| The Helm chart | `oci://ghcr.io/ouroblob/charts/ouroblob` |
| The programs and their `SHA256SUMS` | The [release](https://github.com/ouroblob/ouroblob/releases) of the tag |

There is no image `latest` before 1.0, as versions can still be incompatible.

## Make a release

1. Set the version in `Cargo.toml`, and `version` and `appVersion` in `charts/ouroblob/Chart.yaml`. `cargo check` then sets it in `Cargo.lock`. Merge that.
2. Wait until CI passes on `main`.
3. Tag that commit:

   ```sh
   just release-check v0.3.2
   git tag -s v0.3.2 -m "ouroblob 0.3.2"
   git push origin v0.3.2
   ```

4. Write the notes of the release, before the workflow ends or after it. It never changes the notes of a release that is there, and creates one with a list of the changes otherwise.

A version such as `0.3.2-rc.1` is a pre-release: `helm install` and the link to the latest programs skip it.

## If it fails

Run the failed jobs again. The image gets its tag only when it works on both platforms, and the chart and the programs come after it. If the code must change, make a new version: don't move a tag that others may have.

## Once for the repository

- **Secrets:** the workflow pushes the image as the account `ouroblob` of Docker Hub. In *Settings*, *Secrets and variables*, *Actions* of this repository, set `DOCKERHUB_USERNAME` to `ouroblob`, and `DOCKERHUB_TOKEN` to an access token of that account (*Account settings*, *Personal access tokens*) with the rights *Read & Write*, never to its password. Without them, a release stops before anything is published.
- **The image:** the repository `ouroblob/ouroblob` on Docker Hub need not exist: the first push makes it, with the default privacy of the account, which is public unless somebody has changed it. If it is private, make it public in its settings.
- **The chart:** after the first release, make the package `charts/ouroblob` on ghcr.io public: *Package settings*, *Change visibility*. A new one is private. The image is not there, so this is the only one.
- **If the chart can't be pushed**, check that the organization lets its members create public packages, and that the package gives this repository the role *Write* under *Manage Actions access*.

## The programs

They need Linux with glibc 2.34 or later, such as Ubuntu 22.04, Debian 12 or RHEL 9. The [Dockerfile](../../Dockerfile) builds them on Debian 12 for that, and the workflow runs them on AlmaLinux 9. They are the same as in the image.
