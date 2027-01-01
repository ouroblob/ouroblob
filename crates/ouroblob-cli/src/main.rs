//! The program `ouroblob`: see `ouroblob --help`.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod accept_loss;
mod banner;
mod check;
mod command;
mod compactor;
mod compactor_config;
mod config;
mod config_file;
mod duration;
mod error;
mod files;
mod follow;
mod forget_namespace;
mod gateway;
mod gateway_config;
mod logs;
mod metrics;
mod node;
mod own_clock;
mod shelves;
mod status;
mod stop;
mod upgrade;
mod variables;
mod wait;

use std::env;
use std::io;
use std::io::Write;
use std::process::ExitCode;

use tikv_jemallocator::Jemalloc;

use crate::command::Command;

/// Gives memory back to the system better than that of glibc when several
/// threads use large buffers.
#[global_allocator]
static ALLOCATOR: Jemalloc = Jemalloc;

fn main() -> ExitCode {
    let args = env::args_os().skip(1).collect::<Vec<_>>();
    match Command::parse(&args).and_then(Command::run) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Without a panic when nobody reads it
            let _ = writeln!(io::stderr(), "ouroblob: {error}");
            ExitCode::FAILURE
        }
    }
}
