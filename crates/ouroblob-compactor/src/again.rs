use std::time::Duration;

use compio::time::sleep;
use ouroblob_catalog::Error;
use ouroblob_meta::Error as MetaError;

/// How long to wait before each new try.
const WAITS: [Duration; 4] =
    [Duration::from_millis(500), Duration::from_secs(1), Duration::from_secs(3), Duration::from_secs(10)];

/// Asks the catalog, and again if its store fails for a moment, so that long work doesn't have
/// to start from the beginning.
pub(crate) async fn again<T>(call: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
    for wait in WAITS {
        match call().await {
            Err(Error::Meta(error)) if !matches!(error, MetaError::Invalid { .. }) => {
                tracing::debug!(%error, "ask the catalog again");
                sleep(wait).await;
            }
            result => return result,
        }
    }
    call().await
}
