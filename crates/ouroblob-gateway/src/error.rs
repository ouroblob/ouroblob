use std::io;
use std::net::SocketAddr;

use crate::StoreError;

/// Why the server can't start.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// It can't listen at the address.
    #[error("can't listen at {address}")]
    Listen {
        /// The address.
        address: SocketAddr,
        /// Why not.
        source: io::Error,
    },
    /// A thread to serve requests can't be made.
    #[error("can't start a thread to serve requests")]
    Thread(#[source] io::Error),
    /// The store can't be opened: this is what it said.
    #[error("can't open the store: {0}")]
    Store(String),
    /// A thread ended before it could serve requests, as after a panic.
    #[error("a thread to serve requests has ended")]
    ThreadEnded,
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(match std::error::Error::source(&error) {
            Some(source) => format!("{error}: {source}"),
            None => error.to_string(),
        })
    }
}
