use std::io;
use std::path::PathBuf;

/// Why the program fails.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    /// Nobody can do what the arguments say.
    #[error("wrong arguments, see `ouroblob --help`")]
    Arguments,
    /// The config file can't be read.
    #[error("can't read {}: {source}", path.display())]
    ReadConfig { path: PathBuf, source: io::Error },
    /// The config file has something else in it than it should.
    #[error("wrong config in {}: {source}", path.display())]
    Config { path: PathBuf, source: toml::de::Error },
    /// The output can't be written.
    #[error("can't write the output: {0}")]
    Output(#[source] io::Error),
}
