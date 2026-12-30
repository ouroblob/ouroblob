//! The compactor next to nodes with real shelves, and clients that write, read and
//! delete, in the simulator.
#![cfg(compio_sim)]
#![allow(dead_code, reason = "what uses it is still to come")]

mod client;
mod node;
mod nodes;
mod scene;
