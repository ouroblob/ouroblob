---
name: s3-gateway
description: Configure the S3 gateway of ouroblob, connect clients, and see which parts of S3 work. Use when setting up a gateway or when an S3 client gets an error.
---

# The S3 gateway

```toml
oxia = { address = "oxia:6648", namespace = "default" }
cluster.secret = "${CLUSTER_SECRET}"   # the one that the nodes have: needed to restore lost data

# zone = "a"                   # it reads from nodes in the same zone if it can

[s3]
listen = "0.0.0.0:9000"
# domain = "s3.example.com"    # its subdomains are the buckets then, not only the paths
# region = "us-east-1"         # what clients are told: the one that they ask for if left out
# threads = 4                  # one for each core if left out
# max_connections = 4096
# buffer_mib = 1024            # for what is read ahead or not stored yet: a quarter of the memory if left out

[[s3.keys]]                    # there can be more
access_key = "me"
secret_key = "${SECRET_KEY}"   # a variable of the environment
# read_only = true             # it can only read and list
# buckets = ["a", "logs-*"]    # it can only use these, and sees no others

# [s3.tls]                     # clients need https then
# certificate = "${file:/etc/ouroblob/s3.crt}"   # with those that lead to one that clients trust
# key = "${file:/etc/ouroblob/s3.key}"
```

```sh
export CLUSTER_SECRET SECRET_KEY
ouroblob s3 gateway.toml
```

The command `ouroblob gateway` and the section `[gateway]` are the names of before 0.3.0, and still work. After an upgrade, keep them until [`finish-upgrade`](../upgrading/SKILL.md) is done: 0.2.0 does not know the new ones, so you could not go back.

Clients need its address and a key, and nothing else. There can be many gateways, as they keep nothing themselves. Besides `threads`, a gateway has up to one more thread for each core that makes the MD5 of bodies over 1 MiB, so with few cores these take time from all other requests. About 1.5 MiB of each large body can wait for that, which is not part of `buffer_mib`. `GET /-/healthy` answers `ok` to everybody.

Keys and certificates can [change without a restart](../disks/SKILL.md#changes-without-a-restart): put them in files, as `${file:/path}`. To replace a key, add the new one, let the clients change, and remove the old one. If the secret comes from another place than the rest, `secret_is_for` says which `access_key` it must be for: with another one, the key isn't used. [`[cluster.tls]`](../disks/SKILL.md#tls) encrypts what gateways and nodes send each other.

## What works

| | Works | Different from S3, or not there |
|---|---|---|
| **Buckets** | create, head, list, delete, location | all keys with the right to see a bucket own it; any region is fine |
| **Settings of buckets** | CORS and lifecycle. For the others, GET says that nothing is configured | no others can be set: no versioning, policies, website, replication, logging, notifications or tags |
| **CORS** | PutBucketCors, GetBucketCors, DeleteBucketCors; `OPTIONS` without a signature; the headers in all answers to a request with `Origin`, also in errors, but not if the signature is wrong. Each `OPTIONS` asks Oxia for the bucket if the gateway does not remember it: limit those of a public gateway in front of it | up to 100 rules and 64 KiB; other gateways may go by the old rules for some milliseconds, or for up to 10 seconds if they lose their connection to Oxia |
| **Lifecycle** | PutBucketLifecycleConfiguration, GetBucketLifecycleConfiguration, DeleteBucketLifecycle; `Expiration` after days and `AbortIncompleteMultipartUpload`; filters by prefix, tags and size | the [compactor](../compactor/SKILL.md) does it, so one must run; up to 1000 rules and 64 KiB; rules with dates, other storage classes or versions are refused; no `x-amz-expiration` |
| **Objects** | put, get, head, delete, copy, DeleteObjects, GetObjectAttributes | no append, restore, select, torrent, rename or HTML forms |
| **Headers of objects** | `Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Expires`, metadata of the user up to 2 KB, `response-*` in the query | the only storage class is `STANDARD`; no redirects, object lock or encryption with keys |
| **Tags of objects** | PutObjectTagging, GetObjectTagging, DeleteObjectTagging; `x-amz-tagging` for puts, copies and uploads; `x-amz-tagging-count` | up to 10, as in S3; buckets have none |
| **Reading after a write** | the same gateway shows it at once, and so do lists and new objects through all others | through another gateway, an object that was replaced or deleted can still be read for some milliseconds, or for up to 10 seconds if that gateway loses its connection to Oxia. A copy that is made there in that time can get the old tags of its source. Conditions of writes always count for what is there now |
| **Changes at the same moment** | of several changes of one object, the last one counts, and each that is confirmed was really there | a change without a condition that others overtake again and again gets 503 `SlowDown`, also when several create the same object at once. Clients try that again by themselves |
| **Too many writes** | when clients send more than the disks can write, their data is taken in more slowly | a write that can't begin for about 20 seconds gets 503 `SlowDown`, and clients try it again by themselves |
| **Lists** | ListObjects, ListObjectsV2, ListObjectVersions, with prefix, delimiter, pages and `encoding-type=url` | each object has one version, `null` |
| **Ranges** | one range, `If-Range`, one part with `partNumber` | of several ranges at once, all are ignored |
| **Conditions** | `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since` for reads and for the source of a copy; `If-Match` and `If-None-Match: *` for writes | `If-Match` for deletes (404 if there is no object), but not the others that S3 has only for directory buckets |
| **Uploads in parts** | create, UploadPart, UploadPartCopy, complete, abort, ListParts, ListMultipartUploads | no delimiter for ListMultipartUploads |
| **Checksums** | CRC32, CRC32C, CRC64NVME, SHA1, SHA256 and `Content-MD5`; in headers or trailers; checked, stored and returned | one that the client doesn't send isn't made; not in lists of objects |
| **Checksums of uploads** | of the whole object for CRCs, of those of the parts for the others | for CRC32 and CRC32C of the parts, CompleteMultipartUpload must say `x-amz-checksum-type: COMPOSITE`, not only CreateMultipartUpload |
| **Bodies** | `Content-Length`, `aws-chunked` with and without signatures, `Expect: 100-continue` | up to 5 GiB for one request |
| **Signatures** | version 4, in headers and in URLs. A presigned URL can have `x-amz-` headers in its query, as those of the AWS SDK for JavaScript do. As in S3, checksums there are ignored | no version 2 or 4A, no temporary keys, nothing without a signature but `OPTIONS` |
| **Access** | a list of keys. Each can have all rights, or only read, or only use some buckets, also as the source of a copy: `AccessDenied` otherwise | no ACLs: those that change nothing, such as `private`, are fine, and others are refused |
| **Addresses** | the bucket in the path, or in the host if a domain is configured; HTTP or HTTPS, 1.1 | not both at once; no HTTP/2 |

What isn't there is refused, mostly with `NotImplemented`: also a write with a query parameter that isn't known, or with one of the headers above that don't work.

## Known limits

In rare cases, a deleted object can come back. This needs three things within about half a minute: an object is written under a name that had none, the connection between the gateway and Oxia breaks at that very moment, and the object is deleted before the gateway has its answer. Then the object is there again, although both the write and the delete were confirmed. A second delete removes it for good. Objects that were written longer ago, and those that replace another one, are not affected. For the same reason, several clients that create the same new object at the same moment can get a 503 `SlowDown`, all but one of them. That is no loss: the clients try it again by themselves.

**An upload in parts makes its object only once.** After somebody has replaced or deleted that object, completing the upload again fails with `NoSuchUpload`. Two cases are left, both very rare:

- **Two requests complete the same upload at once**, where there was no object. One makes the object, and another client deletes it. If the gateway of the other request writes at that very moment, and stops or loses Oxia right after that, the deleted object is there again. It may also be there without its data: then it is in lists, but reading it fails, until the [compactor](../compactor/SKILL.md) removes it after about a day. A second delete removes it for good, too.
- **A gateway or compactor of 0.3.1 or older still runs, or did within the last day.** If one of these replaces or deletes the object, and stops or loses Oxia right after that, completing the upload again can put its object back, also over a newer one. So update all gateways and the compactor. Until a day after that, or longer if `min_age` of the compactor is, don't complete an old upload again by hand if others may have changed the object since. Each try to complete it begins that day anew.

An object that was replaced or deleted through another gateway can still be read for up to 10 seconds if a gateway has lost its connection to Oxia, as the table says. In rare cases, that stays so until the gateway is started again: Oxia's client can stop listening to a shard for good, if a server of Oxia shuts down just while the client subscribes to it again. It logs `Background task 'notifications' stopped permanently`.

## Tried with

- The AWS command line, in the tests of `ouroblob-cli`, with real nodes. `just aws-test` runs all of them.
- The S3 tests of Ceph: `just s3-tests`. [expected.txt](../../tests/s3/expected.txt) has those that don't pass, and why.
- By hand: boto3, the AWS SDKs for Java and JavaScript, minio-go, rclone and s5cmd. boto3 signs URLs with version 2 unless it is told `signature_version='s3v4'`.
