---
name: archive
description: Let ouroblob move old objects into a bucket of an S3 server, and read them there. Use to save space on the nodes, to change the key of that bucket, or after a backup of Oxia was restored.
---

# An archive for old data

Old objects can move to a bucket of another S3 server, such as Amazon S3. Clients read them as before, at the same gateway, only slower. The nodes keep no copy.

## Begin

1. Make a bucket for it. It needs no public access, no versions and no lifecycle rules: **nothing else may write or delete there**, and storage classes that need a restore before a read don't work.
2. Make a key that can do only this in that bucket: `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload`, `s3:ListBucket` and `s3:ListBucketMultipartUploads`.
3. If the cluster comes from 0.1.0, [finish the upgrade](../upgrading/SKILL.md). Nothing moves before that.
4. Give **all gateways** this, and restart them:

   ```toml
   [archive]
   endpoint = "https://s3.eu-central-1.amazonaws.com"
   bucket = "my-archive"
   region = "eu-central-1"
   access_key = "${ARCHIVE_ACCESS_KEY}"
   secret_key = "${ARCHIVE_SECRET_KEY}"
   # prefix = "ouroblob/"        # what all names start with
   # bucket_in_host = false      # whether the bucket is in the name of the host, not in the path
   # ca = "${file:/ca.crt}"      # who signs the certificate, if it isn't a public authority
   # timeout = "12s"             # how long a read may take in all
   ```

5. Then give the compactor the same, with

   ```toml
   after = "30d"                 # how old an object must be to move. Without it, none does
   # keep = "0s"                 # how long data stays there after nothing uses it any more
   # wait = "24h"                # nothing there is deleted for so long after each start: 1h or more
   # timeout = "2m"              # how long a request may take
   ```

A gateway without it can't read what has moved. `endpoint`, `bucket` and `prefix` must be the same everywhere, letter by letter, and stay the same. Programs with the SDK need `Client::with_archive`.

On Kubernetes, these are the values `archive.*` of the chart, and the key is in a secret:

```sh
kubectl create secret generic archive --from-literal=access-key=... --from-literal=secret-key=...
# 0.2.0 is not published yet
helm upgrade ouroblob oci://ghcr.io/ouroblob/charts/ouroblob --version 0.2.0 -f my-values.yaml --set archive.existingSecret=archive \
  --set archive.endpoint=https://s3.eu-central-1.amazonaws.com,archive.region=eu-central-1,archive.bucket=my-archive
# Once all gateways are new
helm upgrade ... --set archive.after=30d
```

## What it does

- The compactor writes files of about 256 MiB, reads each back, and only then changes where the objects are. The space on the nodes comes back [after about two days](../compactor/SKILL.md#when-the-space-comes-back).
- Less than 256 MiB of old data stays on the nodes until there is more.
- Of files with little use, the rest moves to new ones. This reads and writes in the archive, for which many providers take money. Deleted files are gone after `min_age`, `delete_delay` and `keep`.
- For `wait` after each start of the compactor nothing in the archive is deleted, so one that restarts more often than that frees nothing there. `ouroblob status` and the metric `ouroblob_archive_waits_seconds` say how long it still waits.
- While the archive is away, nothing moves, reads of old objects fail after `timeout`, and everything else goes on.
- The archive counts as safe. The daily check doesn't look at what is there.

The [metrics](../metrics/SKILL.md) `ouroblob_compactor_volumes_archived_total`, `ouroblob_compactor_bytes_archived_total` and `ouroblob_compactor_archived_freed_total` tell how much has moved.

## Change the key

Put the new one in the configs, or in the secret of Kubernetes. All programs use it after some seconds, without a restart. Then take the old one away.

## Stop using it

Without `after`, nothing more moves, and what is there stays and can be read. There is no command that brings it back: copy such objects to other names, and delete the old ones. Take `[archive]` away only once nothing is there.

## Rules

- **Never run a copy of a cluster on the same archive.** Give it a copy of the bucket before it starts, under another endpoint. If it happens all the same, the one that started last has the archive, and the other one notices that within ten minutes. It leaves the file `shared` there, only reads the old part from then on and begins a new one. As long as that file is there, nobody deletes anything in that part, and `ouroblob status` of both says so. But a cluster whose compactor doesn't run for `wait` can't notice it, and may lose data. The same can happen if the S3 server does a request only hours after it was sent. A `wait` far below a day makes both more likely.
- **A copy of the state can point to data in the archive that is gone:** what the first cluster has deleted there since the copy was made. `keep` helps if it is longer than the copy is old.
- **To end that**, make sure that one of the two clusters is gone or needs nothing there any more. Then delete the file `shared` in the folder that `ouroblob status` names. The compactor of the other one frees space again.
- **After a backup of Oxia was restored**, objects can be in files that were deleted since. `keep` says how long they stay, so set it to more than the age of your oldest backup. Stop the compactors before you restore one, and start them only once you know that old objects can be read. For data on the nodes, `delete_delay` does the same: see [backup](../backup/SKILL.md).
  The log can say then that another cluster uses the archive: that was this one, before. It only reads the old part from then on, so files there that nobody needs stay in the bucket.
- **Never delete anything in the bucket yourself**, also not what looks old. If the file `owner` is missing, nothing moves and nothing is deleted.
