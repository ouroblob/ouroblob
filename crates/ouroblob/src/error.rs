use std::io;

/// Why the program fails.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    /// Nobody can do what the arguments say.
    #[error("wrong arguments, see `ouroblob --help`")]
    Arguments,
    /// The output can't be written.
    #[error("can't write the output: {0}")]
    Output(#[source] io::Error),
}
