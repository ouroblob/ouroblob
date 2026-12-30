use std::env;
use std::io;

use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::error::Error;

/// Writes the logs to stderr from now on: those that `RUST_LOG` asks for, such as
/// `info,ouroblob_node=debug`, or else from level info on.
pub(crate) fn init() -> Result<(), Error> {
    let filter = match env::var("RUST_LOG") {
        Ok(filter) if !filter.is_empty() => filter.parse().map_err(Error::LogFilter)?,
        _ => Targets::new()
            .with_default(LevelFilter::INFO)
            // The Oxia client warns at each of its attempts, and the node tells it once
            .with_target("oxia", LevelFilter::ERROR)
            // This warns when a session can't be closed, which nothing else tells
            .with_target("oxia::session_manager", LevelFilter::WARN),
    };
    // It would tell that stderr is gone on stderr, and panic
    let logs = tracing_subscriber::fmt::layer().with_writer(io::stderr).log_internal_errors(false);
    tracing_subscriber::registry().with(filter).with(logs).init();
    Ok(())
}
