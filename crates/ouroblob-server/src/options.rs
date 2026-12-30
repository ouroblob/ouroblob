use std::net::SocketAddr;
use std::num::NonZeroUsize;

/// How a node serves its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerOptions {
    /// Where it listens. Port 0 is one that is free.
    pub listen: SocketAddr,
    /// The number of data slots, each of which has a thread to itself.
    pub slots: NonZeroUsize,
    /// Where it listens for other nodes, if it does.
    pub internal_listen: Option<SocketAddr>,
}
