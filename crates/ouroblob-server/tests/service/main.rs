//! Clients that talk to the slots of a node over TCP, with shelves on a real disk.
#![cfg(not(compio_sim))]
#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

mod exchange;
mod metrics;
mod node;
mod random;
mod read;
mod replica;
mod write;
