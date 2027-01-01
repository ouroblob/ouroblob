//! Stores objects on three nodes, each a process of the program `ouroblob`, with the
//! SDK. They need Docker, for an Oxia server.

#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

mod boundaries;
mod cluster;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../program/process.rs"]
mod process;
mod stored;
mod three_nodes;
mod values;
