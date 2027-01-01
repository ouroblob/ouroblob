---
name: key-value
description: Store and read values of any size under keys with the Rust crate ouroblob, with conditions, lists, watchers and journals. Use when writing a program against ouroblob without S3, or when one of its calls returns an error such as Unknown or Conflict.
---

# Keys and values from Rust

The crate `ouroblob` stores values from a few bytes to terabytes under keys. It does what [Oxia](https://github.com/oxia-db/oxia) does with small ones, and works without a gateway. S3 has data of its own: neither sees that of the other.

## Before the first value

- **Two namespaces in Oxia:** one for the state of the cluster, as in the config of its nodes, and one for the keys. The config of Oxia's coordinator lists them. `oxia standalone` only has one, so it isn't enough.
- **The runtime is compio** 0.19. A client stays on the thread that made it. For several threads, give each a clone of the same `Builder`: they share what they remember.
- **An open network only:** the client has no TLS, no token for Oxia and no secret of the cluster yet. So it can't use nodes or an Oxia that ask for them. It also can't restore data by itself when all its copies are lost, and has to wait until the compactor has done it.

The crate isn't on crates.io, so `Cargo.toml` names the version by its tag:

```toml
[dependencies]
ouroblob = { git = "https://github.com/ouroblob/ouroblob", tag = "v0.3.2" }
compio = { version = "0.19", features = ["macros"] }
bytes = "1"            # for most programs
futures-util = "0.3"   # for streams, such as lists and watchers
```

That takes Linux, Rust 1.99 or later, and a C compiler. `protoc` isn't needed.

```rust,no_run
use ouroblob::Ouroblob;

#[compio::main]
async fn main() -> ouroblob::Result<()> {
    let builder = Ouroblob::builder().cluster("ouroblob").namespace("default");
    let ouroblob = builder.connect("oxia:6648").await?;
    ouroblob.put("greetings/en", "hello").attribute("language", "English").await?;
    if let Some(found) = ouroblob.get("greetings/en").await? {
        println!("{:?}: {:?}", found.record.attributes, found.value.bytes().await?);
    }
    ouroblob.close().await
}
```

These two namespaces are the defaults, so `Ouroblob::connect("oxia:6648")` does the same.

## Put and get

A value is bytes, a text, or a stream of `Bytes` or `Result<Bytes, E>`. **If a stream can be cut off, it must yield an error then.** Otherwise the value looks whole.

```rust
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt};
use ouroblob::{Ouroblob, Result};

async fn copy(ouroblob: &Ouroblob, data: impl Stream<Item = std::io::Result<Bytes>> + 'static) -> Result<()> {
    ouroblob.put("large", data).await?;                          // never all of it in memory
    let Some(found) = ouroblob.get("large").range(..1 << 20).await? else { return Ok(()) };
    let mut value = found.value;
    while let Some(bytes) = value.try_next().await? {            // or value.bytes(), up to 64 MiB
        println!("{} bytes", bytes.len());
    }
    Ok(())
}
```

- **All or nothing:** a value is there once all of it is stored. If the put fails, the old one stays. If its future is dropped, nobody knows, as after `Unknown`.
- **A reader keeps its version,** also if the key is written or deleted meanwhile. After an hour or more it can end with `Gone`.
- **Others see a new value** some milliseconds later, or up to 10 seconds if their connection to Oxia hangs. `.fresh()` asks Oxia in any case. Your own writes you always see.
- **`head`** returns the record without data. **`update`** changes attributes without writing the data again.

## Conditions

Each write makes a new `version.id`. It only means something together with its key.

```rust
use ouroblob::{Error, Ouroblob, Result};

/// Adds a line, also while others do the same.
async fn add(ouroblob: &Ouroblob, line: &str) -> Result<()> {
    loop {
        let put = match ouroblob.get("lines").fresh().await? {
            None => ouroblob.put("lines", line.to_owned()).if_absent(),
            Some(found) => {
                let old = found.value.bytes().await?;
                let new = [&old[..], b"\n", line.as_bytes()].concat();
                ouroblob.put("lines", new).if_version(found.record.version.id)
            }
        };
        match put.await {
            Err(Error::Conflict { .. }) => {}                    // somebody was faster: again
            result => return result.map(drop),
        }
    }
}
```

## Errors

| Error | What has happened | What to do |
|---|---|---|
| `Conflict`, `NotFound`, `Input`, `TooLarge` | Nothing has changed | It is up to you |
| `Unavailable` | Nothing has changed | Try again later |
| **`Unknown`** | **The answer was lost: it may be done or not, or be done a moment later** | See below |
| `Trimmed` | These records of a journal were freed | Go on from `first` |
| `Lost` | The data of some records of a journal is lost | Go on from `next`, and look at [backup](../backup/SKILL.md) |
| `Restarted` | The journal ends before this number, most likely as somebody has deleted it | Begin with `Sequence::START` |
| `Gone` | The version that was read is gone | Read it again |
| `Invalid`, `NotSupported` | It can't be done like this | Change the call, or the cluster |
| `Unreadable { key, .. }` | The record is damaged, from a newer version, or not from ouroblob. From `connect`: Oxia has lost keys | Look at it, and at [backup](../backup/SKILL.md) |

`if_absent` also says `Unknown` if the key was there when Oxia was asked, but is gone again.

After `Unknown`, don't just do the same again: it could replace what others have written since. **Look first.** An attribute with an id of your own shows whether it was you:

```rust
use ouroblob::{Error, Ouroblob, Result};

/// Returns whether it was this call that has put it.
async fn put_once(ouroblob: &Ouroblob, key: &str, value: &str, id: &str) -> Result<bool> {
    loop {
        let found = match ouroblob.put(key, value).attribute("id", id).if_absent().await {
            Ok(_) => return Ok(true),
            // Also this can be ours, from an earlier turn
            Err(Error::Conflict { .. } | Error::Unknown(_)) => ouroblob.head(key).fresh().await?,
            Err(error) => return Err(error),
        };
        // If nothing is there, it can still come. As it needs an absent key, only one of them can
        if let Some(found) = found {
            return Ok(found.attributes.get("id").is_some_and(|other| other == id));
        }
    }
}
```

**When a connection to Oxia breaks,** its client sends a write again by itself, for up to 30 seconds. Without `if_version`, the first two of these can happen in that time, and the last one in very rare cases:

- A key that was put for the first time, and that others have deleted at once, can come back.
- A `delete` or `delete_range` can also delete what others have written since it began.
- If the leader of a shard changes at that moment, an answer can be wrong, within the first 100 ms. A `delete` that was done can say `NotFound`, or `Conflict` with `if_version`. A `put` or `update` that was done can only say `Conflict` if others have also deleted the key or written it more than eight times since.

## Lists, and the order of keys

`list(start, end)` returns the keys from `start` to before `end`, `scan` also the values. An empty `end` is none. If a `scan` ends with `Unreadable`, another one can go on behind its `key`.

**The order is Oxia's, and by default it isn't that of the bytes:** keys with fewer `/` come first. So `b` comes before `a/1`. The range from `a/` to `a0`, which has all of a folder in the order of the bytes, is empty there: the keys right in the folder are from `a/` to `a//`, and `a/b/c` is somewhere else. For most programs, make the namespace with `keySorting: natural`. It can't be changed later. `delete_range` goes by the same order, so be sure of it before you delete.

```rust
use futures_util::TryStreamExt;
use ouroblob::{Grouped, Ouroblob, Result};

async fn folder(ouroblob: &Ouroblob) -> Result<()> {
    let mut found = ouroblob.list("cats/", "cats0").limit(1000).group_by("/");   // 0 comes right after /
    while let Some(found) = found.try_next().await? {
        match found {
            Grouped::One(key) => println!("{key}"),
            Grouped::Group(start) => println!("{start}..."),                     // jumps over it
        }
    }
    Ok(())
}
```

`group_by` needs the natural order. The nearest key to another one: `get(key).before()`, `.at_or_before()`, `.at_or_after()`, `.after()`.

**Several programs in one namespace:** a prefix doesn't keep them apart by itself.

- The nearest key can be one of another program. With the default order, `get("x:a/c").at_or_before()` can find `y:a`, as all keys without `/` come before it. So compare the key that comes back with your prefix.
- `delete_range("x:a", "x:a/")` also deletes `x:b` and `y:a` there. Use a start and an end with as many `/`, such as `x:a/` to `x:a/~`, or give each program a namespace of its own.

## Partitions, indexes, and keys that go away

- **`partition(p)`** keeps keys together on one shard of Oxia. Every later call for the key has to name the partition, or it finds nothing. For `list`, `scan` and `delete_range` it only chooses the shard: they also take in other keys there.
- **`index(name, key)`** lets a value be found by a second key: `get(key).by_index(name)`, `list(start, end).by_index(name)`.
- **`ephemeral()`** lets the key go away when the client is closed, or isn't heard of for 15 seconds (`session_timeout`). Whoever updates such a key gets it: it goes away with that client then.
- **`sequence(partition, steps)`** adds numbers to the key. No other key may start with this key, `-` and a digit, or the numbers are wrong and values can be replaced: `log-1` next to `log` is such a one. If a connection breaks, a value can be there under two numbers. For a log, take a journal, which has neither problem.

## Watch

```rust
use futures_util::StreamExt;
use ouroblob::{Event, Ouroblob, Result};

async fn follow(ouroblob: &Ouroblob) -> Result<()> {
    let mut events = ouroblob.watch("cats/").prefix().with_current().await?;
    while let Some(event) = events.next().await {
        match event {
            Event::Put { key, version, size } => println!("{key} is {} with {size} bytes", version.id),
            Event::Delete { key } => println!("{key} is gone"),
            Event::DeleteRange { start, end } => println!("{start} to {end} are gone"),
            Event::Current => println!("that was all there is now"),
            Event::Missed => println!("read everything again"),
            _ => {}
        }
    }
    Ok(())
}
```

- The changes of one key come in order. Of many quick ones, only the last is sure to come, and one can come twice.
- **After a `DeleteRange`,** a `Put` follows for each watched key that is still there in that range, once for each shard. Don't delete wide ranges often where somebody watches many keys.
- **`Missed`** comes when the client was away for longer than Oxia keeps the changes, an hour by default.
- **A watcher can go silent without `Missed`.** This is a fault of Oxia's client, and a version without it isn't out yet. If a server of Oxia shuts down just while the client subscribes to it again, the client gives up this shard for good: changes of its keys don't come any more, while those of other shards do. With a single shard, the stream ends instead. It logs with `tracing`: `Background task 'notifications' stopped permanently`. Begin a new watcher then. **If you must not miss a change,** also begin a new watcher `with_current` from time to time. Keys that it doesn't tell before `Current` are gone. `follow` of a journal isn't affected, as it also looks by itself.
- **After the same fault, `get` can return a value that is up to 10 seconds old,** until the program is started again. `.fresh()` always asks Oxia.
- Each watcher gets every change of the whole namespace from Oxia, and chooses then. Keep them few in a busy one.
- The stream ends when the client is closed. If it ends before that, begin a new one.
- With the default order, `with_current` for a prefix reads all keys that come after it.

## Journals

A journal has records with growing numbers. It begins with its first record.

```rust
use futures_util::TryStreamExt;
use ouroblob::{Ouroblob, Result, Sequence};

async fn log(ouroblob: &Ouroblob) -> Result<()> {
    let journal = ouroblob.journal("visits");
    let (first, second) = (journal.append("tom"), journal.append("kim"));        // stored together
    let (first, _) = (first.await?, second.await?);
    let mut entries = journal.follow(Sequence::START);                           // read() ends at the last one
    while let Some(entry) = entries.try_next().await? {
        println!("{}: {:?}", entry.sequence, entry.value);
    }
    journal.trim(first).await
}
```

- **There are gaps** in the numbers. Whoever sees a record sees all before it.
- **After `Unknown`,** the record may be there, or come within some minutes. If you append it again, it can be there twice. To keep the order, what this client appends next waits until that is settled, about 6 minutes at most. If you don't need the order, take another client.
- **The clocks of Oxia's servers** should be right to a minute. If they aren't, `append` takes longer or fails, but nothing is lost or comes twice.
- **`follow(Sequence::END)`** begins at the end as it is once Oxia is first asked. A record that is appended at that moment may come or not.
- **`Trimmed { first }`:** the records before `first` are gone. Go on from there.
- All keys that begin with the name and `:journal-` belong to it. Whoever writes or deletes one breaks it.
- **A `delete_range` over everything deletes journals, too.** The numbers begin at 1 again. Whoever reads gets `Restarted`, unless there are as many records as before by then: nobody can tell that.

## Give up a namespace

**Never take a namespace out of the config of Oxia first.** Then its keys are gone, which looks like a loss: the compactor doesn't delete its data any more, nor what lies in the same files, and no disk that you take out of service counts as empty. Have the cluster forget it instead. That takes the same command twice, with a day in between:

1. Stop all programs that use the namespace.
2. Close it. This takes about a minute, as it looks twice for programs that use it:

   ```sh
   ouroblob forget-namespace /etc/ouroblob/compactor.toml NAMESPACE --delete-data                 # any config with [oxia]
   ouroblob forget-namespace /etc/ouroblob/compactor.toml NAMESPACE --delete-data --delete-keys   # if it still has keys
   ```

   Nobody can use the namespace from then on, but **nothing is deleted yet**. `ouroblob status` shows it as given up. If that was wrong, open it again, with all that it had:

   ```sh
   ouroblob forget-namespace /etc/ouroblob/compactor.toml NAMESPACE --take-back
   ```

3. A day later, run the command of step 2 again. **After that there is no way back:** the keys go at once, and the data after some days, like all that is deleted. Nothing is deleted if you never run it.
4. Take the namespace out of the config of Oxia, or use its name for a new one. **Use the name again only once no run of this command is left, and every program of the old namespace has ended,** also those on machines that are away: one that comes back can replace keys of the new namespace for some seconds, and the data of these is deleted later.

What it refuses, and what to do then:

- **A program uses the namespace.** Stop it. One that has crashed counts for some seconds more. A program that has lost Oxia for longer than a minute isn't seen, nor one whose machine or VM is suspended. It closes its client within about 10 seconds once it is back, and says so in its log. **What it writes in these seconds is confirmed, but goes with the namespace.** So stop programs before you suspend their machine, or wake them up before you give up their namespace.
- **It still has keys.** Look whether somebody needs them, or add `--delete-keys`.
- **Oxia has lost some of it,** so an empty namespace may not be empty. Bring that [back](../backup/SKILL.md#oxia-has-lost-records), or add `--delete-keys`.
- **Oxia doesn't have it,** as somebody has taken it out of the config already. Better put it back. Otherwise add `--delete-keys`: then Oxia is asked for three minutes, and if it always says so, the namespace is given up without a look for keys and programs.
- **The cluster has lost what it knew of it.** Run [`ouroblob accept-loss` with its name](../backup/SKILL.md#oxia-has-lost-records) first.

If the command stops halfway, run it again or take it back. Once it has begun to delete keys, it only goes on.

## Limits

| | |
|---|---|
| Key with its partition | about 4000 bytes |
| Attributes and indexes of a value | 1 MiB, better a few KB |
| Time for one put | 12 hours |
| `value.bytes()` | 64 MiB. `bytes_up_to` takes more, and the stream any size |
| Record of a journal | 8 MiB |
| Keys that start with `__ouroblob/`, indexes with a `/` or that start with `__ouroblob` | not allowed |
| Copies of each value | 3, for all values at once |
| Space of what is deleted or replaced | comes back after about two days |
| Several keys in one change | not possible |
