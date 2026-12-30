use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::Read;

/// How long to try while the store of the catalog fails.
const TIMEOUT: Duration = Duration::from_secs(10);
/// How long to wait before the next try.
const PAUSE: Duration = Duration::from_millis(200);

/// Writes an object to the catalog, and tries again while its store fails.
///
/// An earlier try may have written the object although it has failed, and then the
/// object itself is what the condition of the next one finds. That is no reason to
/// say that it failed. Only the store failing until the end leaves it open.
pub(crate) async fn object_commit<C: Catalog>(
    catalog: &C,
    bucket: &str,
    name: &str,
    object: &NewObject,
    mut condition: Condition<'_>,
) -> Result<(), Error> {
    let start = Instant::now();
    let mut failure = None;
    let mut was_there = false;
    loop {
        match catalog.object_commit(bucket, name, object.clone(), condition).await {
            Ok(_) => return Ok(()),
            Err(error @ Error::Meta(_)) if start.elapsed() < TIMEOUT => {
                failure = Some(error);
                sleep(PAUSE).await;
            }
            // Somebody has replaced or deleted it since
            Err(Error::ConditionFailed { .. }) if was_there => return Ok(()),
            Err(error @ Error::ConditionFailed { .. }) => {
                let Some(last) = failure.take() else { return Err(error) };
                if object.chunks.is_empty() {
                    // Any other empty object looks the same
                    return Err(last);
                }
                let found = match catalog.object_get(bucket, name, Read::Fresh).await {
                    Err(error @ Error::Meta(_)) if start.elapsed() < TIMEOUT => {
                        failure = Some(error);
                        sleep(PAUSE).await;
                        continue;
                    }
                    found => found?,
                };
                // No other object has the same chunks
                was_there = found.is_some_and(|found| match found.contents {
                    Contents::Chunks(chunks) => chunks == object.chunks,
                    Contents::Parts { .. } => false,
                });
                if !was_there {
                    return Err(error);
                }
                // The earlier try may have stopped halfway, so do it once more
                condition = Condition::IfMatch(&object.etag);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Does something in the catalog that can be done again, until its store doesn't fail.
pub(crate) async fn until_known<T>(attempt: impl AsyncFn() -> Result<T, Error>) -> Result<T, Error> {
    let start = Instant::now();
    loop {
        match attempt().await {
            Err(Error::Meta(_)) if start.elapsed() < TIMEOUT => sleep(PAUSE).await,
            result => return result,
        }
    }
}
