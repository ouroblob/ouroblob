use std::num::NonZeroUsize;
use std::time::Duration;

use ::oxia::Bytes;
use lru::LruCache;
use ouroblob_types::Stopwatch;

use crate::key;

/// Remembers what records hold, or that there are none, by their keys.
///
/// It is only as good as what it is told about changes, so it remembers nothing
/// until [`Self::turn_on`]. As some changes may never be heard of, it also
/// forgets everything after a while.
#[derive(Debug)]
pub(crate) struct Cache {
    /// The one that wasn't used for the longest time goes when it is full.
    records: LruCache<String, Record>,
    max_age: Duration,
    on: bool,
    last_read: ReadId,
}

/// Tells the reads of a cache from each other.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReadId(u64);

#[derive(Debug)]
struct Record {
    read: ReadId,
    /// Since the read began. The value may have changed at any time after it, also while
    /// the machine slept.
    since: Stopwatch,
    /// Nothing until the read has its answer.
    answer: Option<Option<Bytes>>,
}

impl Cache {
    /// Makes one for so many records, none of them older than `max_age`.
    pub(crate) fn new(limit: NonZeroUsize, max_age: Duration) -> Self {
        Self { records: LruCache::new(limit), max_age, on: false, last_read: ReadId::default() }
    }

    /// Remembers records from now on. From now on, it also has to be told about
    /// every change.
    pub(crate) fn turn_on(&mut self) {
        self.on = true;
    }

    /// Forgets everything, and remembers nothing from now on.
    pub(crate) fn turn_off(&mut self) {
        self.on = false;
        self.clear();
    }

    /// Returns the value of the record, or that there is none, if that is known.
    pub(crate) fn get(&mut self, key: &str) -> Option<Option<Bytes>> {
        let record = self.records.get(key)?;
        if record.since.elapsed() >= self.max_age {
            self.records.pop(key);
            return None;
        }
        record.answer.clone()
    }

    /// Notes that somebody is about to ask the store for a record.
    pub(crate) fn begin_read(&mut self, key: &str) -> ReadId {
        self.last_read.0 += 1;
        if self.on {
            let record = Record { read: self.last_read, since: Stopwatch::start(), answer: None };
            self.records.put(key.to_owned(), record);
        }
        self.last_read
    }

    /// Remembers the answer of the store, unless the record may have changed since
    /// the read began.
    pub(crate) fn end_read(&mut self, key: &str, read: ReadId, answer: Option<Bytes>) {
        if let Some(record) = self.records.get_mut(key)
            && record.read == read
        {
            record.answer = Some(answer);
        }
    }

    /// Forgets a record that has changed, along with the reads of it that have no
    /// answer yet. The list of the nodes changes with each of its records.
    pub(crate) fn forget(&mut self, key: &str) {
        if key.starts_with(key::NODES) {
            self.records.pop(key::NODES);
        }
        self.records.pop(key);
    }

    /// Forgets all records, as any of them may have changed.
    pub(crate) fn clear(&mut self) {
        self.records.clear();
    }
}

#[cfg(test)]
#[path = "tests/cache.rs"]
mod tests;
