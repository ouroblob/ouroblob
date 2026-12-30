use std::fmt;
use std::net::SocketAddr;
use std::num::NonZeroUsize;

/// How the server runs.
#[derive(Clone, Debug)]
pub struct ServerOptions {
    /// Where it listens. Port 0 is any that is free.
    pub address: SocketAddr,
    /// Who may use it. All of them have full rights.
    pub keys: Vec<AccessKey>,
    /// The domain whose subdomains are the buckets, such as `s3.example.com` for
    /// `bucket.s3.example.com`. The path can have the bucket all the same.
    pub domain: Option<String>,
    /// The region that clients are told. If not given, each hears the one that it signs
    /// its requests for. Any is fine there.
    pub region: Option<String>,
    /// How many threads serve requests. If not given, one for each core.
    pub threads: Option<NonZeroUsize>,
    /// How many connections it has at most, of all threads together. More are closed
    /// at once.
    pub max_connections: usize,
}

impl ServerOptions {
    /// Listens at `address` for those who have one of the keys.
    pub fn new(address: SocketAddr, keys: Vec<AccessKey>) -> Self {
        Self { address, keys, domain: None, region: None, threads: None, max_connections: 4096 }
    }
}

/// What a client signs its requests with.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessKey {
    /// Its public name.
    pub access_key: String,
    /// The secret that only the client and the server know.
    pub secret_key: String,
}

impl fmt::Debug for AccessKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessKey").field("access_key", &self.access_key).finish_non_exhaustive()
    }
}
