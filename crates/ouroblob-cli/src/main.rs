//! The program `ouroblob`: see `ouroblob --help`.

mod banner;
mod command;
mod config;
mod config_file;
mod error;
mod files;
#[allow(dead_code, reason = "the command that uses it is still to come")]
mod gateway_config;
mod logs;
mod node;
mod stop;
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
