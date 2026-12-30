use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;

use crate::Error;
use crate::Read;
use crate::key;

/// How long to try while the store can't be reached, if nothing else is said.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long to wait before the next try.
const PAUSE: Duration = Duration::from_millis(200);
/// How many records to read at once.
pub(crate) const PAGE: usize = 1000;

/// The catalog in the store of the cluster state. What it remembers is shared by
/// all clones of the store.
#[derive(Clone, Debug)]
pub struct RecordCatalog<S> {
    pub(crate) store: S,
    /// How long to try while the store can't be reached.
    pub(crate) patience: Duration,
}

impl<S: Meta + Records> RecordCatalog<S> {
    /// Returns the catalog in this store.
    pub fn new(store: S) -> Self {
        Self { store, patience: PATIENCE }
    }

    /// Does something that can be done again, until the store can be reached or `end`
    /// has come.
    pub(crate) async fn until<T>(
        &self,
        end: Instant,
        attempt: impl AsyncFn() -> Result<T, Error>,
    ) -> Result<T, Error> {
        loop {
            match attempt().await {
                Err(error) if self.wait(&error, end).await => {}
                result => return result,
            }
        }
    }

    /// Waits a moment before the next try. Returns false if there is none, as `end` has
    /// come or trying again doesn't help.
    pub(crate) async fn wait(&self, error: &Error, end: Instant) -> bool {
        let again = matches!(error, Error::Meta(ouroblob_meta::Error::Unreachable(_)))
            && Instant::now() + PAUSE < end;
        if again {
            sleep(PAUSE).await;
        }
        again
    }

    pub(crate) async fn read(&self, key: &str, read: Read) -> Result<Option<Bytes>, Error> {
        Ok(match read {
            Read::Cached => self.store.record_get_cached(key).await?,
            Read::Fresh => self.store.record_get(key).await?.map(|record| record.value),
        })
    }

    /// Reads the records whose keys start with `prefix`.
    pub(crate) fn pages(&self, prefix: &str) -> Pages<'_, S> {
        Pages { store: &self.store, start: Some(prefix.to_owned()), end: key::after(prefix) }
    }

    /// Deletes a record, whatever is in it.
    pub(crate) async fn record_remove(&self, key: &str) -> Result<(), Error> {
        while let Some(found) = self.store.record_get(key).await? {
            self.store.record_delete(key, found.version).await?;
        }
        Ok(())
    }
}

/// Reads a range of records in several steps.
pub(crate) struct Pages<'a, S> {
    store: &'a S,
    /// Nothing once the end was reached.
    start: Option<String>,
    end: String,
}

impl<S: Records> Pages<'_, S> {
    /// Leaves out the records before this key.
    pub(crate) fn skip_to(&mut self, key: String) {
        self.start = self.start.take().map(|start| start.max(key));
    }

    /// Returns the next records, or nothing after the last ones.
    pub(crate) async fn next(&mut self) -> Result<Option<Vec<StoredRecord>>, Error> {
        let Some(start) = self.start.take() else { return Ok(None) };
        let page = self.store.record_scan(&start, &self.end, PAGE).await?;
        if page.len() == PAGE {
            self.start = page.last().map(|last| format!("{}\0", last.key));
        }
        Ok(Some(page))
    }
}

#[cfg(test)]
#[path = "tests/retries.rs"]
pub(crate) mod tests;
