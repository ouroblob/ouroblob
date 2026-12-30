use std::cell::Cell;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use ouroblob_catalog::Error;
use ouroblob_meta::Error as MetaError;

/// How long the store may fail until nobody waits for it any more.
const PATIENCE: Duration = Duration::from_secs(15);
/// How long to wait before the first new try, and twice as long each time.
const FIRST_WAIT: Duration = Duration::from_millis(500);

/// Asks the catalog again if its store fails for a moment, so that long work doesn't have to
/// start from the beginning.
#[derive(Debug, Default)]
pub(crate) struct Again {
    /// Since when nothing has worked.
    failing: Cell<Option<Instant>>,
}

impl Again {
    pub(crate) async fn call<T>(&self, call: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
        let mut wait = FIRST_WAIT;
        loop {
            let result = call().await;
            match &result {
                Err(Error::Meta(error)) if !matches!(error, MetaError::Invalid { .. }) => {
                    let since = self.failing.get().unwrap_or_else(Instant::now);
                    self.failing.set(Some(since));
                    if since.elapsed() >= PATIENCE {
                        return result;
                    }
                    tracing::debug!(%error, "ask the catalog again");
                    sleep(wait).await;
                    wait *= 2;
                }
                _ => {
                    self.failing.set(None);
                    return result;
                }
            }
        }
    }
}
