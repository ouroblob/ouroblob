# Development rules

Rules for everyone working on ouroblob, people and coding agents alike.

## Build and test

All tasks run through [`just`](https://github.com/casey/just). `just check` is what every change must pass. It needs Docker, for the tests that run a real Oxia server.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other projects. Specifications and observed behavior are fine.
- **A panic is a bug.** Outside tests, use `expect("why it can't fail")`, not `unwrap()`.
- **Nothing blocks a thread** in a node, gateway or compactor: no `std::fs`, no `spawn_blocking`, no call that can wait for a disk. Go through compio. `clippy.toml` refuses the usual ones.
- **Dependencies** are declared once in the root `Cargo.toml`; crates inherit them with `{ workspace = true }`.
- **Crates live under `crates/`**, flat.
- **`lib.rs` and `mod.rs` hold declarations only.** Code lives in files named after what they hold.
- **Logic is inline**, where it is used. A helper has more than one caller, and a few larger files are better than many tiny ones.
- **Unit tests live in `src/tests/`**, at the path of the module they test (`src/id.rs` → `src/tests/id.rs`).
- **Style:** [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html), on top of rustfmt and clippy.

### What can still wait

These remain, and nothing else should be added to them:

- **Names of hosts** are looked up with `getaddrinfo` in the thread pool of compio, whenever the Oxia client, the SDK or the compactor connects to an address with a name. A slow DNS server delays that connection, but no runtime thread. grpc-compio has a DNS client of its own over UDP, behind its feature `dns-records`, but nobody else can call it yet, and it reads `/etc/resolv.conf` with calls that block.
- **Without io_uring**, compio does all work with files in its thread pool. The programs warn about that when they start.
- **The MD5 of large bodies** is made by a few threads of the gateway, as many as there are cores at most. They only compute, and no other thread waits for them.
- **Closing a file** that is dropped happens on the runtime thread.
- **Calls that the kernel answers from memory** are made directly, each with a comment: `fstatvfs`, `fstat`, the UUID of a file system, a lock that doesn't wait, and small files in `/proc` and `/sys`.

## Documentation

The README stays short. Guides for users live in `skills/`: a folder for each topic, with a `SKILL.md` that starts with its `name` and `description`.

## Commits

- Small commits, one logical change each, with a message that starts with the area (`volume: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
