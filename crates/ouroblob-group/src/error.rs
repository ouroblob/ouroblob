/// Why parity can't be computed, or a volume can't be restored.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The caller passed something wrong.
    #[error("wrong argument: {reason}")]
    InvalidArgument {
        /// What is wrong with it.
        reason: &'static str,
    },
    /// Too few volumes can be read to restore one.
    #[error("only {read} of the {needed} volumes that it takes can be read: {reason}")]
    NotEnough {
        /// How many were read.
        read: usize,
        /// How many it takes.
        needed: usize,
        /// Why the last one failed.
        reason: String,
    },
}

impl Error {
    pub(crate) fn invalid(reason: &'static str) -> Self {
        Self::InvalidArgument { reason }
    }
}
