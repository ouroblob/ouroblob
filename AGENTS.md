# Development rules

Rules for everyone working on ouroblob, people and coding agents alike.

## Build and test

All tasks run through [`just`](https://github.com/casey/just). `just check` is what every change must pass. It needs Docker, for the tests that run a real Oxia server.

## Code

- **All code is our own.** Don't copy or translate code, comments or tests from other projects. Specifications and observed behavior are fine.
- **A panic is a bug.** Outside tests, use `expect("why it can't fail")`, not `unwrap()`.
- **Dependencies** are declared once in the root `Cargo.toml`; crates inherit them with `{ workspace = true }`.
- **Crates live under `crates/`**, flat.
- **`lib.rs` and `mod.rs` hold declarations only.** Code lives in files named after what they hold.
- **Unit tests live in `src/tests/`**, at the path of the module they test (`src/id.rs` → `src/tests/id.rs`).
- **Style:** [Google's Rust style guide](https://google.github.io/styleguide/rustguide.html), on top of rustfmt and clippy.

## Commits

- Small commits, one logical change each, with a message that starts with the area (`volume: ...`, `docs: ...`).
- Sign off every commit (`git commit -s`).
- No `Co-Authored-By` trailers and no "generated with" lines.
