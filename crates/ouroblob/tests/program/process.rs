use std::process::Command;

/// The program, without what the environment says about its logs.
pub fn program() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ouroblob"));
    command.env_remove("RUST_LOG");
    command
}
