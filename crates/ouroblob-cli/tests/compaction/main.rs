//! A compactor next to nodes that are processes of the program `ouroblob`. They need
//! Docker, for an Oxia server.

#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../objects/cluster.rs"]
mod cluster;
mod groups;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../program/process.rs"]
mod process;
mod restore;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../objects/stored.rs"]
mod stored;
