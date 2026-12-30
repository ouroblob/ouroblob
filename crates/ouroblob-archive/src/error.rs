/// Why the archive can't do something.
#[must_use]
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The options make no sense.
    #[error("wrong options of the archive: {0}")]
    Options(String),
    /// There is no such object, also after asking again.
    #[error("the archive has no {0}")]
    NotFound(String),
    /// What is in the archive is not what was written there.
    #[error("the archive is damaged at {0}")]
    Damaged(String),
    /// The server doesn't want to do that, and wouldn't if it were asked again.
    #[error("the archive refuses it with {status} {code}: {message}")]
    Refused {
        /// The status of HTTP.
        status: u16,
        /// The code of S3, or empty.
        code: String,
        /// What the server says to people.
        message: String,
    },
    /// The server can't be reached, doesn't answer in time, or fails, also after asking
    /// again. What was asked for may be done all the same.
    #[error("the archive can't be used now: {0}")]
    Unavailable(String),
}
