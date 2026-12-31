//! Stores objects in ouroblob, and reads them.

#![cfg_attr(test, allow(clippy::disallowed_methods, reason = "a test may block its thread"))]

mod archives;
mod buffer_budget;
mod chunk_writer;
mod client;
#[cfg(not(compio_sim))]
mod connect;
mod copies;
mod door;
mod error;
#[allow(dead_code, reason = "the next patches use it")]
mod exchange;
mod nodes;
mod object;
mod object_reader;
mod object_writer;
#[doc(hidden)]
pub mod objects;
mod restores;
