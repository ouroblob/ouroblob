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
    /// Whether every chunk is on disk before it is confirmed. If not, the system has it
    /// then, and it is synced within about 5 seconds: only a power cut can lose it. Those
    /// that ask for it are on disk in any case.
    pub sync: bool,
}
