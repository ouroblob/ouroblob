//! Stores objects on three nodes, each a process of the program `ouroblob`, with the
//! SDK. They need Docker, for an Oxia server.

#[allow(dead_code, reason = "not all of it is used yet")]
mod cluster;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../program/process.rs"]
mod process;
mod three_nodes;
