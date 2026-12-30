/// Why a node can't serve its clients.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The slots can't start, or one of them has failed.
    #[error("can't serve the clients: {0}")]
    Slots(#[from] grpc_compio::transport::Error),
    /// The slots have ended without an error, but nobody has stopped them.
    #[error("the data slots have ended")]
    Ended,
}
