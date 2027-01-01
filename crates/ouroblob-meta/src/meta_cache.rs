use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::time::Duration;

use bytes::Bytes;
use futures_channel::oneshot;
use lru::LruCache;
use ouroblob_metrics::Counter;
use ouroblob_metrics::Page;
use ouroblob_types::Stopwatch;

use crate::Error;
use crate::RecordVersion;
use crate::StoredRecord;
use crate::key;

/// How old a remembered record can be. The client of Oxia doesn't tell when it hears of no
/// changes for a while, so this bounds how old an answer can be then.
pub(crate) const MAX_AGE: Duration = Duration::from_secs(10);
/// What a remembered record takes besides its key and its value, about.
const OVERHEAD: u64 = 200;

/// The reads of records that this process has remembered, and all others.
static HITS: Counter = Counter::new();
static MISSES: Counter = Counter::new();

/// The records that a process remembers, for all of its threads.
///
/// It is told of every change in the store, a moment later, and forgets the record then.
/// While nobody listens to the changes, it remembers nothing. That a record isn't there is
/// never remembered.
///
/// What it returns is never older than what it has returned before, or than what this
/// process has written: whatever reads or writes a record goes through it, and if two do
/// that at once and don't end with the same version, then none is remembered.
///
/// A key can have a 0 byte with something after it. All of these are told of the changes of the key
/// before it, and of each other: the keys of users are remembered with their partition there, and
/// the changes don't say it.
///
/// Its lock is only held for a few steps, never while something is waited for.
#[derive(Clone, Debug)]
pub struct MetaCache(Arc<Mutex<State>>);

#[derive(Debug)]
struct State {
    /// How many bytes to use at most, and how many are used.
    limit: u64,
    used: u64,
    /// Whether somebody listens to the changes, and hears of them now.
    has_listener: bool,
    is_on: bool,
    /// Goes up when everything is forgotten. What is from before that goes bit by bit.
    era: u64,
    /// The one that wasn't used for the longest time goes when it is full.
    records: LruCache<Arc<str>, Record>,
    /// The keys of these records.
    keys: BTreeSet<Arc<str>>,
    /// The calls of the store that have no answer yet.
    calls: BTreeMap<String, Vec<Call>>,
    last_call: u64,
}

#[derive(Debug)]
struct Record {
    value: Bytes,
    version: RecordVersion,
    /// Since the call began that it is from.
    since: Stopwatch,
    era: u64,
}

/// A read or a write of a record.
#[derive(Debug)]
struct Call {
    id: u64,
    since: Stopwatch,
    /// Nothing if it began while nobody was listening.
    era: Option<u64>,
    seen: Seen,
    /// Those who wait for the answer of a read, and nothing for a write.
    waiting: Option<Vec<oneshot::Sender<Answer>>>,
}

/// What was heard of a record since a call began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    Nothing,
    /// Only this version.
    One(i64),
    /// More than one, or that it is gone.
    More,
}

/// What those hear who wait for the read of another one. An error is only told as such.
type Answer = Result<Option<StoredRecord>, ()>;

/// What has become of a record by a call.
#[derive(Debug)]
pub(crate) enum Outcome<'a> {
    /// It has this value.
    Is(&'a StoredRecord),
    /// It isn't there, or nobody knows what it is now.
    Unknown,
    /// A read has failed, which says nothing.
    Failed,
    /// Nobody waits for it any more. A write may be done all the same.
    Dropped,
}

/// A call of the store that has begun, until [`Self::end`] or until it is dropped.
#[derive(Debug)]
pub(crate) struct Begun<'a> {
    cache: &'a MetaCache,
    key: &'a str,
    id: u64,
}

/// Listens to the changes, until it is dropped.
#[derive(Debug)]
pub(crate) struct Listening(MetaCache);

impl MetaCache {
    /// Makes one that uses about so many bytes of memory at most.
    pub fn new(limit: u64) -> Self {
        Self(Arc::new(Mutex::new(State {
            limit,
            used: 0,
            has_listener: false,
            is_on: false,
            era: 0,
            records: LruCache::unbounded(),
            keys: BTreeSet::new(),
            calls: BTreeMap::new(),
            last_call: 0,
        })))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Whatever a panic leaves behind, it is only used if all of it fits together
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Writes how often it was of use, and how much it has.
    pub fn metrics(&self, page: &mut Page) {
        let reads = [("result=\"hit\"", HITS.get()), ("result=\"miss\"", MISSES.get())];
        let help = "The reads of records, and whether this process has remembered them.";
        page.counter("ouroblob_cache_reads_total", help, reads);
        let used = self.lock().used as f64;
        page.gauge(
            "ouroblob_cache_bytes",
            "What the records take that are remembered.",
            [(String::new(), used)],
        );
    }

    /// Returns a record from here if it can, and otherwise reads it. Several at once for
    /// the same one do only one real read.
    pub(crate) async fn read(
        &self,
        key: &str,
        real: impl AsyncFn() -> Result<Option<StoredRecord>, Error>,
    ) -> Result<Option<StoredRecord>, Error> {
        let (mut is_first, mut has_waited) = (true, false);
        loop {
            let answer = {
                let mut state = self.lock();
                if let Some(record) = state.get(key) {
                    HITS.add(u64::from(is_first));
                    return Ok(Some(record));
                }
                MISSES.add(u64::from(is_first));
                is_first = false;
                let era = state.is_on.then_some(state.era);
                // One that may have read what is old by now is of no use. Nor is one that hangs
                let is_fine = |call: &Call| {
                    call.seen == Seen::Nothing && call.era == era && call.since.elapsed() < MAX_AGE
                };
                let joined = state
                    .calls
                    .get_mut(key)
                    .and_then(|calls| calls.iter_mut().find(|call| call.waiting.is_some() && is_fine(call)));
                joined.and_then(|call| call.waiting.as_mut()).map(|waiting| {
                    let (sender, receiver) = oneshot::channel();
                    waiting.push(sender);
                    receiver
                })
            };
            let Some(answer) = answer else { return self.read_now(key, real).await };
            match answer.await {
                Ok(Ok(Some(record))) => return Ok(Some(record)),
                // It may have been created since that read began. All others that were on their way
                // then are of no use any more, so the next one begins now
                Ok(Ok(None)) if !has_waited => has_waited = true,
                Ok(Ok(None)) => return Ok(None),
                Ok(Err(())) => return Err(Error::Unreachable("another read of it has failed".into())),
                // Whoever read it doesn't want it any more
                Err(oneshot::Canceled) => {}
            }
        }
    }

    /// Returns a record if it is here.
    pub(crate) fn known(&self, key: &str) -> Option<StoredRecord> {
        self.lock().get(key)
    }

    /// Reads a record from the store, whatever is known here.
    pub(crate) async fn read_now(
        &self,
        key: &str,
        real: impl AsyncFn() -> Result<Option<StoredRecord>, Error>,
    ) -> Result<Option<StoredRecord>, Error> {
        let begun = self.begin(key, true);
        let found = real().await;
        begun.end(match &found {
            Ok(Some(record)) => Outcome::Is(record),
            Ok(None) => Outcome::Unknown,
            Err(_) => Outcome::Failed,
        });
        found
    }

    /// Says that a call of the store for a record is about to begin.
    pub(crate) fn begin<'a>(&'a self, key: &'a str, is_read: bool) -> Begun<'a> {
        let mut state = self.lock();
        state.last_call += 1;
        let id = state.last_call;
        let call = Call {
            id,
            since: Stopwatch::start(),
            era: state.is_on.then_some(state.era),
            seen: Seen::Nothing,
            waiting: is_read.then(Vec::new),
        };
        state.calls.entry(key.to_owned()).or_default().push(call);
        Begun { cache: self, key, id }
    }

    /// Says that a record has this version now, or that it is gone or nobody knows.
    pub(crate) fn note_changed(&self, key: &str, version: Option<i64>) {
        let mut state = self.lock();
        state.note_changed(key, version);
        // This list changes with each of its records
        if key.starts_with(key::NODES) {
            state.note_changed(key::NODES, None);
        }
    }

    /// Says what the first `limit` records from `start` to before `end` are now. Whoever has
    /// seen them must not get older ones after that, nor any that is gone.
    ///
    /// The list of all nodes is remembered under a key that the store doesn't have. So a list of a
    /// range with that key would always make it forgotten, and it would be read again.
    pub(crate) fn note_listed(&self, start: &str, end: &str, limit: usize, found: &[StoredRecord]) {
        let mut state = self.lock();
        for record in found {
            state.note_changed(&record.key, Some(record.version.0));
        }
        // It says nothing about what comes after the last one if there may be more
        let last = found.last().filter(|_| found.len() >= limit);
        let is_listed = |key: &str| last.map_or(key < end, |last| key <= last.key.as_str());
        let is_gone = |key: &&str| found.binary_search_by(|record| record.key.as_str().cmp(key)).is_err();
        let from = (Bound::Included(start), Bound::Unbounded);
        let remembered = state.keys.range::<str, _>(from).map(|key| &**key).take_while(|key| is_listed(key));
        let called = state.calls.range::<str, _>(from).map(|(key, _)| key.as_str());
        let called = called.take_while(|key| is_listed(key));
        let gone: Vec<_> = remembered.chain(called).filter(is_gone).map(str::to_owned).collect();
        gone.iter().for_each(|key| state.note_changed(key, None));
    }

    /// Forgets all records, as any of them may have changed.
    #[cfg(any(test, not(compio_sim)))]
    pub(crate) fn clear(&self) {
        self.lock().era += 1;
    }

    /// Becomes the one that listens to the changes, unless there is one.
    pub(crate) fn listen(&self) -> Option<Listening> {
        let mut state = self.lock();
        (!std::mem::replace(&mut state.has_listener, true)).then(|| Listening(self.clone()))
    }
}

impl State {
    fn get(&mut self, key: &str) -> Option<StoredRecord> {
        if !self.is_on {
            return None;
        }
        let Record { value, version, since, era } = self.records.get(key)?;
        if *era != self.era || since.elapsed() >= MAX_AGE {
            self.forget(key);
            return None;
        }
        Some(StoredRecord { key: key.to_owned(), value: value.clone(), version: *version })
    }

    fn forget(&mut self, key: &str) {
        if let Some(record) = self.records.pop(key) {
            self.keys.remove(key);
            self.used -= OVERHEAD + key.len() as u64 + record.value.len() as u64;
        }
    }

    fn note_changed(&mut self, key: &str, version: Option<i64>) {
        if self.records.peek(key).is_some_and(|record| Some(record.version.0) != version) {
            self.forget(key);
        }
        // Those with a 0 byte after it come right behind it
        let is_with = |other: &str| other.starts_with(key) && other.as_bytes().get(key.len()) == Some(&0);
        let from = (Bound::Excluded(key), Bound::Unbounded);
        let with = self.keys.range::<str, _>(from).take_while(|other| is_with(other));
        let is_old = |other: &&Arc<str>| {
            self.records.peek(&***other).is_some_and(|record| Some(record.version.0) != version)
        };
        for other in with.filter(is_old).cloned().collect::<Vec<_>>() {
            self.forget(&other);
        }
        let here = (Bound::Included(key), Bound::Unbounded);
        let calls = self.calls.range_mut::<str, _>(here);
        for call in
            calls.take_while(|(other, _)| *other == key || is_with(other)).flat_map(|(_, calls)| calls)
        {
            call.seen = match (call.seen, version) {
                (Seen::Nothing, Some(version)) => Seen::One(version),
                (Seen::One(seen), Some(version)) if seen == version => call.seen,
                _ => Seen::More,
            };
        }
    }
}

impl Begun<'_> {
    /// Says what has become of the record.
    pub(crate) fn end(self, outcome: Outcome<'_>) {
        self.finish(&outcome);
        // It is said already
        std::mem::forget(self);
    }

    fn finish(&self, outcome: &Outcome<'_>) {
        let mut state = self.cache.lock();
        let calls = state.calls.get_mut(self.key).expect("each call is there until its end");
        let index = calls.iter().position(|call| call.id == self.id).expect("it is there");
        let call = calls.swap_remove(index);
        if calls.is_empty() {
            state.calls.remove(self.key);
        }
        let version = match outcome {
            Outcome::Is(record) => Some(record.version.0),
            _ => None,
        };
        let says_nothing = match outcome {
            Outcome::Is(_) | Outcome::Unknown => false,
            Outcome::Failed => true,
            Outcome::Dropped => call.waiting.is_some(),
        };
        if !says_nothing {
            let all = self.key.split_once('\0').map_or(self.key, |(before, _)| before);
            state.note_changed(all, version);
        }
        if let Outcome::Is(record) = outcome {
            let is_newest = match call.seen {
                Seen::Nothing => true,
                Seen::One(seen) => seen == record.version.0,
                Seen::More => false,
            };
            state.forget(self.key);
            let size = OVERHEAD + self.key.len() as u64 + record.value.len() as u64;
            if is_newest && state.is_on && call.era == Some(state.era) && size <= state.limit / 8 {
                // The rest of the answer that it is a part of may be large
                let value = Bytes::copy_from_slice(&record.value);
                let era = state.era;
                let record = Record { value, version: record.version, since: call.since, era };
                let key: Arc<str> = self.key.into();
                state.keys.insert(key.clone());
                state.records.put(key, record);
                state.used += size;
            }
            while state.used > state.limit
                && let Some((key, record)) = state.records.pop_lru()
            {
                state.keys.remove(&key);
                state.used -= OVERHEAD + key.len() as u64 + record.value.len() as u64;
            }
        }
        drop(state);
        for waiting in call.waiting.into_iter().flatten() {
            _ = waiting.send(match outcome {
                Outcome::Is(record) => Ok(Some((*record).clone())),
                Outcome::Unknown => Ok(None),
                Outcome::Failed => Err(()),
                // One of them reads it
                Outcome::Dropped => return,
            });
        }
    }
}

impl Drop for Begun<'_> {
    fn drop(&mut self) {
        self.finish(&Outcome::Dropped);
    }
}

impl Listening {
    /// Says whether all changes are heard of from now on.
    pub(crate) fn set_on(&self, is_on: bool) {
        let mut state = self.0.lock();
        state.is_on = is_on;
        state.era += 1;
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        self.set_on(false);
        self.0.lock().has_listener = false;
    }
}

#[cfg(test)]
#[path = "tests/meta_cache.rs"]
pub(crate) mod tests;
