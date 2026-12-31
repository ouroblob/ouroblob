//! Runs the program `ouroblob` as a process.

#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

mod accept_loss;
mod arguments;
mod client;
mod compactor;
mod finish_upgrade;
mod forget_namespace;
mod gateway;
mod metrics;
mod node;
mod oxia;
mod process;
