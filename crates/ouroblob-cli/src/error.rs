use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;

use tracing_subscriber::filter::ParseError;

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
    #[error("wrong config in {}: {reason}", path.display())]
    Config { path: PathBuf, reason: String },
    /// The config file names a variable that the environment doesn't have, or a file that can't be read.
    #[error("wrong config in {}: `${{{name}}}` must name a variable of the environment, or a file as in `${{file:/path}}`", path.display())]
    Variable { path: PathBuf, name: String },
    /// The certificates make no sense, or don't belong together.
    #[error("wrong certificates in the config: {0}")]
    Certificates(#[source] ouroblob_trust::TlsError),
    /// Nodes and gateways that run can't begin or end to use TLS, or go to the next step.
    #[error("TLS begins or ends, or takes its next `step`, only with a restart")]
    Restart,
    /// The connection to Oxia stays as it is.
    #[error("`[oxia.tls]`, and whether there is a `token`, change only with a restart")]
    OxiaRestart,
    /// They would not understand what the others write after the upgrade.
    #[error("these are still older, so the upgrade isn't finished: {0}")]
    OldParts(String),
    /// It would go on, and doesn't know what is written from now on.
    #[error(
        "the cluster has the new format, but a compactor that is older or hangs still works. Stop all \
         compactors that are older, and run this again"
    )]
    OldCompactor,
    /// Nobody can tell who may use the gateway.
    #[error("wrong keys in the config: {0}")]
    Keys(String),
    /// `RUST_LOG` makes no sense.
    #[error("wrong RUST_LOG: {0}")]
    LogFilter(#[source] ParseError),
    /// The program can't do anything without its runtime.
    #[error("can't start the runtime: {0}")]
    Runtime(#[source] io::Error),
    /// Signals can't be received.
    #[error("can't wait for signals: {0}")]
    Signal(#[source] io::Error),
    /// The node can't start or go on.
    #[error(transparent)]
    Node(#[from] ouroblob_node::Error),
    /// The node can't serve its users.
    #[error(transparent)]
    Server(#[from] ouroblob_server::Error),
    /// The gateway can't start.
    #[error(transparent)]
    Gateway(#[from] ouroblob_s3::Error),
    /// The compactor can't start.
    #[error(transparent)]
    Compactor(#[from] ouroblob_compactor::Error),
    /// The cluster state can't be read or changed.
    #[error(transparent)]
    Meta(#[from] ouroblob_meta::Error),
    /// Some namespaces of users can't be reached. All others are done.
    #[error("the loss is accepted, but not for these namespaces with keys of users. Do it again later: {0}")]
    NamespacesNotAccepted(String),
    /// Somebody has not said that they know what happens.
    #[error(
        "all data of the values in the namespace {0} will be deleted: say that you want that with --delete-data"
    )]
    DeletesData(String),
    /// It wasn't given up now, but an earlier run has closed it.
    #[error("{0}. The namespace stays closed: run this with --take-back to open it")]
    StaysClosed(#[source] ouroblob_meta::Error),
    /// Something can't be done with a shelf.
    #[error("{0}")]
    Shelf(String),
    /// Nobody can ask how the program is.
    #[error("can't listen at {address} for the metrics: {source}")]
    Metrics { address: SocketAddr, source: io::Error },
    /// The catalog can't be read.
    #[error("can't read the catalog: {0}")]
    Catalog(#[source] ouroblob_catalog::Error),
    /// The check has found something.
    #[error("some copies are bad and not replaced yet: the log of the compactor says why")]
    BadCopies,
    /// The output can't be written.
    #[error("can't write the output: {0}")]
    Output(#[source] io::Error),
}
