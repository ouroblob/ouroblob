//! What a check of all copies has found, which compares what the shelves have with what the
//! catalog lists. There is a record for the last check of each shelf, and one for the check
//! that runs, so that another process can go on with it.

use std::collections::BTreeMap;

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::keep_unknown;
use ouroblob_meta::read_record;
use ouroblob_types::ShelfId;
use prost::Message;

use crate::Error;
use crate::RecordCatalog;
use crate::encoding::invalid;

/// The keys of all of them start with it, and no others.
const CHECKS: &str = "check:";
/// The one that runs. It comes after those of the shelves, which go on with a digit.
const RUNNING: &str = "check:running";

/// What a check has found on a shelf. Each number counts copies of chunks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShelfCheck {
    /// When it began, in milliseconds since 1970.
    pub began_ms: u64,
    /// When it ended, or 0 if it still runs.
    pub ended_ms: u64,
    /// How many were compared.
    pub compared: u64,
    /// How many could not be compared, as the shelf was away or its node has failed.
    pub skipped: u64,
    /// How many are damaged, or can't be read.
    pub damaged: u64,
    /// How many are other chunks than the catalog lists there.
    pub other: u64,
    /// How many aren't there.
    pub missing: u64,
    /// How many of these three were replaced by good ones, or are in a group that is being
    /// restored.
    pub mended: u64,
}

impl ShelfCheck {
    /// Returns how many copies were bad, whether they were replaced or not.
    pub fn bad(&self) -> u64 {
        self.damaged + self.other + self.missing
    }

    /// Returns how many bad ones are still so.
    pub fn left(&self) -> u64 {
        self.bad().saturating_sub(self.mended)
    }
}

/// A check that isn't done yet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunningCheck {
    /// When it began, in milliseconds since 1970.
    pub began_ms: u64,
    /// Where to go on, if it isn't at the start.
    pub next: Option<String>,
    /// What it has found so far.
    pub shelves: BTreeMap<ShelfId, ShelfCheck>,
}

/// The results of checks.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Checks {
    /// Returns the last check of each shelf that ever had one.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn check_list(&self) -> Result<BTreeMap<ShelfId, ShelfCheck>, Error>;

    /// Returns the check that runs, or has stopped before its end.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn check_running(&self) -> Result<Option<RunningCheck>, Error>;

    /// Writes how far the check is that runs.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn check_save(&self, check: &RunningCheck) -> Result<(), Error>;

    /// Ends a check. A shelf of which nothing was compared keeps the result of the one before.
    ///
    /// # Errors
    ///
    /// When the store fails. The check still runs then.
    async fn check_end(&self, check: &RunningCheck, ended_ms: u64) -> Result<(), Error>;
}

#[derive(Clone, PartialEq, Message)]
struct StoredCheck {
    #[prost(uint64, tag = "1")]
    began_ms: u64,
    #[prost(uint64, tag = "2")]
    ended_ms: u64,
    #[prost(uint64, tag = "3")]
    compared: u64,
    #[prost(uint64, tag = "4")]
    skipped: u64,
    #[prost(uint64, tag = "5")]
    damaged: u64,
    #[prost(uint64, tag = "6")]
    other: u64,
    #[prost(uint64, tag = "7")]
    missing: u64,
    #[prost(uint64, tag = "8")]
    mended: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredRunning {
    #[prost(uint64, tag = "1")]
    began_ms: u64,
    #[prost(string, optional, tag = "2")]
    next: Option<String>,
    #[prost(btree_map = "uint64, message", tag = "3")]
    shelves: BTreeMap<u64, StoredCheck>,
}

fn store(check: &ShelfCheck) -> StoredCheck {
    let ShelfCheck { began_ms, ended_ms, compared, skipped, damaged, other, missing, mended } = *check;
    StoredCheck { began_ms, ended_ms, compared, skipped, damaged, other, missing, mended }
}

fn restore(check: StoredCheck) -> ShelfCheck {
    let StoredCheck { began_ms, ended_ms, compared, skipped, damaged, other, missing, mended } = check;
    ShelfCheck { began_ms, ended_ms, compared, skipped, damaged, other, missing, mended }
}

impl<S: Meta + Records> RecordCatalog<S> {
    /// Writes a record, whatever is there. Only one process does that.
    async fn check_write<T: Message + Default>(&self, key: &str, value: &T) -> Result<(), Error> {
        loop {
            let found = self.store.record_get(key).await?;
            let (old, version) = found.map(|found| (found.value, found.version)).unzip();
            // One that a newer version has written is left to that
            let old = old.unwrap_or_default();
            read_record::<T>(key, &old)?;
            let value = keep_unknown::<T>(value.encode_to_vec(), &old);
            if self.store.record_put(key, value, version).await?.is_some() {
                return Ok(());
            }
        }
    }
}

impl<S: Meta + Records> Checks for RecordCatalog<S> {
    async fn check_list(&self) -> Result<BTreeMap<ShelfId, ShelfCheck>, Error> {
        let mut pages = self.pages(CHECKS);
        let mut checks = BTreeMap::new();
        while let Some(page) = pages.next().await? {
            for found in page.iter().filter(|found| found.key != RUNNING) {
                let shelf = found.key[CHECKS.len()..].parse();
                let shelf = shelf.map_err(|_| invalid(&found.key, "it has no shelf"))?;
                checks.insert(ShelfId::new(shelf), restore(read_record(&found.key, &found.value)?));
            }
        }
        Ok(checks)
    }

    async fn check_running(&self) -> Result<Option<RunningCheck>, Error> {
        let Some(found) = self.store.record_get(RUNNING).await? else { return Ok(None) };
        let StoredRunning { began_ms, next, shelves } = read_record(RUNNING, &found.value)?;
        let shelves = shelves.into_iter().map(|(shelf, check)| (ShelfId::new(shelf), restore(check)));
        Ok(Some(RunningCheck { began_ms, next, shelves: shelves.collect() }))
    }

    async fn check_save(&self, check: &RunningCheck) -> Result<(), Error> {
        let RunningCheck { began_ms, next, shelves } = check;
        let shelves = shelves.iter().map(|(shelf, check)| (shelf.get(), store(check))).collect();
        self.check_write(RUNNING, &StoredRunning { began_ms: *began_ms, next: next.clone(), shelves }).await
    }

    async fn check_end(&self, check: &RunningCheck, ended_ms: u64) -> Result<(), Error> {
        for (shelf, found) in &check.shelves {
            if found.compared > 0 || found.skipped == 0 {
                let found = ShelfCheck { began_ms: check.began_ms, ended_ms, ..*found };
                self.check_write(&format!("{CHECKS}{:020}", shelf.get()), &store(&found)).await?;
            }
        }
        // Last, as whoever stops before goes on with it
        self.record_remove(RUNNING).await
    }
}

#[cfg(test)]
#[path = "tests/check.rs"]
mod tests;
