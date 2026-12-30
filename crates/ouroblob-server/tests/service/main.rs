//! Clients that talk to the slots of a node over TCP, with shelves on a real disk.
#![cfg(not(compio_sim))]

mod node;
mod read;
mod replica;
mod write;
