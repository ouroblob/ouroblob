//! The program `ouroblob`: see `ouroblob --help`.

mod banner;
mod command;
mod config;
mod error;
mod logs;
mod node;

use std::env;
use std::io;
use std::io::Write;
use std::process::ExitCode;

use crate::command::Command;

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
