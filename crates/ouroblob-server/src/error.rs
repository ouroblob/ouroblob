/// Why a node can't serve its clients.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The slots can't start, or one of them has failed.
    #[error("can't serve the clients: {0}")]
    Slots(#[from] grpc_compio::transport::Error),
}
