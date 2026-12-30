//! Keeps old volumes in a bucket of any S3 server.

#[expect(dead_code, reason = "the next patch uses it")]
mod connection;
mod error;

pub use error::Error;
