use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use xxhash_rust::xxh3::xxh3_64;

use crate::Error;
use crate::KeyOrder;
use crate::clock::now_ms;
use crate::keys::Deleted;
use crate::keys::Expected;
use crate::keys::HIDDEN;
use crate::keys::KeyChange;
use crate::keys::KeyPlace;
use crate::keys::KeyPut;
use crate::keys::KeyRecord;
use crate::keys::KeyVersion;
use crate::keys::Keys;
use crate::keys::Nearest;
use crate::keys::around_hidden;
use crate::memory::wait_a_turn;

/// How many shards it has. A record is on that of its partition, or of its key without one.
const SHARDS: u64 = 4;

/// Returns the shard of a partition, or of a key without one, as Oxia does with as many: they cut
/// the low 32 bits of the hash into equal ranges.
fn shard_of(partition: &str) -> u64 {
    ((xxh3_64(partition.as_bytes()) & u64::from(u32::MAX)) * SHARDS) >> 32
}

/// Returns what Oxia sorts an entry of an index by. A key that ends with `//` counts as if it had
/// one more `/` than outside of an index, and the key of the record is escaped as in a URL.
fn entry(index_key: &str, key: &str) -> String {
    let mut entry = format!("{index_key}\x01");
    for byte in key.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' => entry.push(char::from(byte)),
            byte if b"-_.~$&+=:@".contains(&byte) => entry.push(char::from(byte)),
            byte => entry += &format!("%{byte:02X}"),
        }
    }
    entry
}

/// A namespace of users in memory, for tests. Clones are the same one.
#[derive(Clone, Debug)]
pub struct MemoryNamespace {
    order: KeyOrder,
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    /// By the key and the shard. So whoever asks for a partition also finds what else is on its
    /// shard, and a key with two partitions can be one record or two, all as in Oxia.
    records: BTreeMap<(String, u64), Record>,
    /// How many writes there were on each shard. Two keys can have the same version by chance.
    writes: [i64; SHARDS as usize],
    sessions: i64,
    is_away: bool,
    is_losing_changes: bool,
    /// Whether a new key can be written twice by [`KeyFault::Repeated`].
    repeats_new: bool,
    /// The next fault, and how many writes go well before it.
    fault: Option<(usize, KeyFault)>,
    /// Writes that are still on their way, and when they come.
    late: Vec<(Instant, LateWrite)>,
    /// The shard whose changes are told late, and those that wait.
    slow_shard: Option<u64>,
    waiting: Vec<KeyChange>,
    listeners: Vec<Listener>,
}

#[derive(Debug)]
struct Listener {
    sender: mpsc::UnboundedSender<KeyChange>,
    /// How many of those that waited then are from before it listened.
    skips: usize,
}

#[derive(Clone, Debug)]
struct Record {
    put: KeyPut,
    version: KeyVersion,
}

/// What can go wrong with a write in a [`MemoryNamespace`]. Each says how long the answer takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyFault {
    /// It is only done at the end of this time.
    Slow(Duration),
    /// It is done, but its answer is lost, and the client sends it again after this time. The
    /// writer only hears the second answer. For a key that must not be there yet, it is like
    /// [`Lost`](Self::Lost), unless [`set_repeating_new`](MemoryNamespace::set_repeating_new) says
    /// otherwise.
    Repeated(Duration),
    /// It is done, but the writer hears that it has failed.
    Lost(Duration),
    /// It isn't done, and has failed.
    Dropped(Duration),
    /// The writer hears that it has failed, but it is done later.
    Late {
        /// When the writer hears it.
        answer: Duration,
        /// When it is done, also since the start of the write.
        done: Duration,
    },
}

/// Something that is done later.
struct LateWrite(Box<dyn FnOnce(&mut State) + Send>);

impl fmt::Debug for LateWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LateWrite")
    }
}

/// The keys of a [`MemoryNamespace`], as one process sees them.
#[derive(Clone, Debug)]
pub struct MemoryKeys {
    namespace: MemoryNamespace,
    session: i64,
    identity: String,
    is_closed: Arc<AtomicBool>,
}

impl MemoryNamespace {
    /// How many shards it has.
    pub const SHARDS: u64 = SHARDS;

    /// Makes one without keys.
    pub fn new(order: KeyOrder) -> Self {
        Self { order, state: Arc::default() }
    }

    /// Connects a process, which has a session of its own.
    pub fn connect(&self, identity: &str) -> MemoryKeys {
        let mut state = self.lock();
        state.sessions += 1;
        let (session, is_closed) = (state.sessions, Arc::default());
        MemoryKeys { namespace: self.clone(), session, identity: identity.to_owned(), is_closed }
    }

    /// Makes every operation fail, or work again, as when the store can't be reached.
    pub fn set_away(&self, is_away: bool) {
        self.lock().is_away = is_away;
    }

    /// Makes a write or a delete go wrong, after so many that go well.
    pub fn fail_write(&self, after: usize, fault: KeyFault) {
        self.lock().fault = Some((after, fault));
    }

    /// Says whether the client can also send a write again that needs an absent key. If others have
    /// deleted it in between, that brings it back.
    pub fn set_repeating_new(&self, is_repeating: bool) {
        self.lock().repeats_new = is_repeating;
    }

    /// Returns whether a fault that was set is still to come, and forgets it.
    pub fn clear_fault(&self) -> bool {
        self.lock().fault.take().is_some()
    }

    /// Tells nobody what changes from now on, as when they are cut off for longer than the store
    /// keeps it. Once it is over, all who listen hear [`KeyChange::Missed`].
    pub fn set_losing_changes(&self, is_losing: bool) {
        let mut state = self.lock();
        if std::mem::replace(&mut state.is_losing_changes, is_losing) && !is_losing {
            let missed = |listener: &Listener| listener.sender.unbounded_send(KeyChange::Missed).is_ok();
            state.listeners.retain(missed);
        }
    }

    /// Tells the changes of this shard only once another one is slow, or none. As with Oxia, those
    /// of several shards have no order: a range that was deleted is told by each, and one can still
    /// tell it after another one has told of what was written since.
    pub fn set_slow_shard(&self, shard: Option<u64>) {
        let mut state = self.lock();
        state.slow_shard = shard;
        let waiting = std::mem::take(&mut state.waiting);
        state.listeners.retain_mut(|Listener { sender, skips }| {
            let mut new = waiting.iter().skip(std::mem::take(skips));
            new.all(|change| sender.unbounded_send(change.clone()).is_ok())
        });
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Like [`lock`](Self::lock), unless it is away.
    fn reach(&self) -> Result<MutexGuard<'_, State>, Error> {
        let mut state = self.lock();
        // Nobody can tell when these are done before somebody looks
        let now = Instant::now();
        while let Some(next) =
            (0..state.late.len()).filter(|at| state.late[*at].0 <= now).min_by_key(|at| state.late[*at].0)
        {
            let (_, LateWrite(write)) = state.late.remove(next);
            write(&mut state);
        }
        if state.is_away { Err(Error::Unreachable("the test says so".into())) } else { Ok(state) }
    }

    /// Returns what each shard has from `start` to before `end`, in its order, with the key that the
    /// records have in the index, if one is asked for.
    fn range(&self, state: &State, start: &str, end: &str, place: &KeyPlace) -> Vec<Vec<KeyRecord>> {
        let asked = place.partition.as_deref().map(shard_of);
        let shards = (0..SHARDS).filter(|shard| asked.is_none_or(|asked| asked == *shard));
        let found = shards.map(|shard| {
            let mut found = Vec::new();
            for ((key, _), record) in state.records.iter().filter(|((_, of), _)| *of == shard) {
                let mut add = |sorted_by: String, index_key| {
                    let is_in = self.order.compare(&sorted_by, start).is_ge()
                        && (end.is_empty() || self.order.compare(&sorted_by, end).is_lt());
                    if is_in {
                        let (key, value, version) =
                            (key.clone(), record.put.value.clone(), record.version.clone());
                        found.push((sorted_by, KeyRecord { key, value, version, index_key }));
                    }
                };
                match &place.index {
                    None => add(key.clone(), None),
                    Some(index) => {
                        for (_, index_key) in record.put.indexes.iter().filter(|(name, _)| name == index) {
                            add(entry(index_key, key), Some(index_key.clone()));
                        }
                    }
                }
            }
            found.sort_by(|(a, _), (b, _)| self.order.compare(a, b));
            found.into_iter().map(|(_, found)| found).collect()
        });
        found.collect()
    }

    /// Compares records of two shards, as the client of Oxia does.
    fn compare(&self, a: &KeyRecord, b: &KeyRecord) -> Ordering {
        let by_index = match (&a.index_key, &b.index_key) {
            (Some(a), Some(b)) => self.order.compare(a, b),
            _ => Ordering::Equal,
        };
        by_index.then_with(|| self.order.compare(&a.key, &b.key))
    }
}

impl State {
    /// Returns the fault of the write that is about to be done.
    fn next_fault(&mut self) -> Option<KeyFault> {
        let (after, fault) = self.fault.take()?;
        if after > 0 {
            self.fault = Some((after - 1, fault));
            return None;
        }
        Some(fault)
    }

    fn tell(&mut self, shard: u64, change: &KeyChange) {
        if self.is_losing_changes {
            return;
        }
        if self.slow_shard == Some(shard) {
            self.waiting.push(change.clone());
            return;
        }
        self.listeners.retain(|listener| listener.sender.unbounded_send(change.clone()).is_ok());
    }
}

impl MemoryKeys {
    /// Like [`MemoryNamespace::reach`], unless this process has closed its client.
    fn reach(&self) -> Result<MutexGuard<'_, State>, Error> {
        if self.is_closed.load(Relaxed) { Err(Error::Closed) } else { self.namespace.reach() }
    }

    fn put_now(&self, state: &mut State, mut put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error> {
        if put.is_ephemeral && self.is_closed.load(Relaxed) {
            return Err(Error::Store("the session has ended".into()));
        }
        let shard = shard_of(put.partition.as_deref().unwrap_or(&put.key));
        if !put.steps.is_empty() {
            let is_allowed = put.partition.is_some() && put.expected == Expected::Any && put.steps[0] > 0;
            if !is_allowed {
                return Err(Error::Refused("steps need a partition, no condition, and more than 0".into()));
            }
            // Whatever comes last before the highest number counts, also what was written without
            // steps, and a number without a step stays
            let (order, end) = (self.namespace.order, format!("{}-{:020}", put.key, u64::MAX));
            let before = state
                .records
                .keys()
                .filter(|(key, other)| *other == shard && order.compare(key, &end).is_lt());
            let last = before.map(|(key, _)| key.as_str()).max_by(|a, b| order.compare(a, b));
            let last = last.and_then(|last| last.strip_prefix(&put.key)?.strip_prefix('-'));
            let last: Vec<_> = last.map(|last| last.split('-').collect()).unwrap_or_default();
            let mut made = put.key.clone();
            for index in 0..last.len().max(put.steps.len()) {
                let digits = |text: &str| text.chars().take(20).take_while(char::is_ascii_digit).count();
                let old = last.get(index).map_or(Ok(0), |text| text[..digits(text)].parse::<u64>());
                let step = put.steps.get(index).copied().unwrap_or_default();
                let next = old.ok().and_then(|old| old.checked_add(step)).filter(|next| *next < u64::MAX);
                let Some(next) = next else {
                    return Err(Error::Store(
                        "the last key has something else than numbers, or no more".into(),
                    ));
                };
                made += &format!("-{next:020}");
            }
            put.key = made;
        }
        let place = (put.key.clone(), shard);
        let old = state.records.get(&place).map(|record| record.version.clone());
        let is_expected = match put.expected {
            Expected::Any => true,
            Expected::Absent => old.is_none(),
            Expected::Version(id) => old.as_ref().is_some_and(|old| old.id == id),
        };
        if !is_expected {
            return Ok(None);
        }
        let writes = &mut state.writes[shard as usize];
        *writes += 1;
        let id = *writes;
        let modified_ms = now_ms();
        let version = KeyVersion {
            id,
            modifications: old.as_ref().map_or(0, |old| old.modifications + 1),
            created_ms: old.map_or(modified_ms, |old| old.created_ms),
            modified_ms,
            session: put.is_ephemeral.then_some(self.session),
            identity: put.is_ephemeral.then(|| self.identity.clone()),
        };
        let key = put.key.clone();
        state.records.insert(place, Record { put, version: version.clone() });
        state.tell(shard, &KeyChange::Put { key: key.clone(), version: version.id });
        Ok(Some((key, version)))
    }

    /// Does a write, or lets it go wrong. As with a real store, others can come before and after it.
    async fn write<T>(
        &self,
        is_new: bool,
        run: impl Fn(&mut State) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        wait_a_turn().await;
        let done = {
            let mut state = self.reach()?;
            let mut fault = state.next_fault();
            if let Some(KeyFault::Repeated(answer)) = fault
                && is_new
                && !state.repeats_new
            {
                fault = Some(KeyFault::Lost(answer));
            }
            match fault {
                None => Ok(run(&mut state)?),
                Some(fault) => {
                    let (KeyFault::Slow(answer)
                    | KeyFault::Repeated(answer)
                    | KeyFault::Lost(answer)
                    | KeyFault::Dropped(answer)
                    | KeyFault::Late { answer, .. }) = fault;
                    if matches!(fault, KeyFault::Repeated(_) | KeyFault::Lost(_)) {
                        // The answer is lost, also a bad one
                        let _ = run(&mut state);
                    }
                    Err((answer, fault))
                }
            }
        };
        let done = match done {
            Ok(done) => Ok(done),
            Err((answer, KeyFault::Slow(_) | KeyFault::Repeated(_))) => {
                sleep(answer).await;
                // It was sent, so it is done although the client is closed, which only hears nothing
                let done = run(&mut *self.namespace.reach()?);
                if self.is_closed.load(Relaxed) {
                    Err(Error::Unreachable("no answer came".into()))
                } else {
                    done
                }
            }
            Err((answer, fault)) => {
                if let KeyFault::Late { done, .. } = fault {
                    let write = move |state: &mut State| {
                        let _ = run(state);
                    };
                    self.namespace.lock().late.push((Instant::now() + done, LateWrite(Box::new(write))));
                }
                sleep(answer).await;
                Err(Error::Unreachable("no answer came".into()))
            }
        };
        wait_a_turn().await;
        done
    }

    /// Ends the session, as when the process has ended, or nobody has heard of it for too long.
    pub fn end_session(&self) {
        let mut state = self.namespace.lock();
        let is_ours = |record: &Record| record.version.session == Some(self.session);
        let ours: Vec<_> = state
            .records
            .iter()
            .filter(|(_, record)| is_ours(record))
            .map(|(place, _)| place.clone())
            .collect();
        for place in ours {
            state.records.remove(&place);
            state.tell(place.1, &KeyChange::Delete { key: place.0 });
        }
    }
}

/// Returns the numbers that steps have added to `key` in `found`, if it is made of that.
fn numbers(key: &str, found: &str) -> Option<Vec<u64>> {
    let numbers = found.strip_prefix(key)?.strip_prefix('-')?.split('-');
    numbers.map(|number| if number.len() == 20 { number.parse().ok() } else { None }).collect()
}

impl Keys for MemoryKeys {
    fn order(&self) -> KeyOrder {
        self.namespace.order
    }

    async fn put(&self, put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error> {
        let (keys, is_new) = (self.clone(), put.expected == Expected::Absent);
        self.write(is_new, move |state| keys.put_now(state, put.clone())).await
    }

    async fn get(&self, key: &str, nearest: Nearest, place: &KeyPlace) -> Result<Option<KeyRecord>, Error> {
        wait_a_turn().await;
        let state = self.reach()?;
        let (order, no_index) = (self.namespace.order, place.index.is_none());
        let mut place = place.clone();
        if nearest == Nearest::Equal && no_index {
            // It is only looked for where it would be
            place.partition.get_or_insert_with(|| key.to_owned());
        }
        let is_shown =
            |found: &KeyRecord| !found.key.starts_with(HIDDEN) || key.starts_with(HIDDEN) || !no_index;
        let is_last = matches!(nearest, Nearest::AtOrBefore | Nearest::Before);
        // Each shard tells its nearest
        let of_shards = self.namespace.range(&state, "", "", &place).into_iter().filter_map(|mut found| {
            found.retain(is_shown);
            let compared = |found: &KeyRecord| match &found.index_key {
                Some(index_key) => order.compare(&entry(index_key, ""), &entry(key, "")),
                None => order.compare(&found.key, key),
            };
            let equal = found.iter().position(|found| compared(found).is_eq());
            let before = found.iter().rposition(|found| compared(found).is_lt());
            let after = found.iter().position(|found| compared(found).is_gt());
            let nearest = match nearest {
                Nearest::Equal => equal,
                Nearest::AtOrBefore => equal.or(before),
                Nearest::AtOrAfter => equal.or(after),
                Nearest::Before => before,
                Nearest::After => after,
            };
            nearest.map(|at| found.swap_remove(at))
        });
        Ok(of_shards.reduce(|a, b| if self.namespace.compare(&a, &b).is_lt() == is_last { b } else { a }))
    }

    async fn delete(&self, key: &str, expected: Expected, partition: Option<&str>) -> Result<Deleted, Error> {
        let place = (key.to_owned(), shard_of(partition.unwrap_or(key)));
        let delete = move |state: &mut State| {
            let found = state.records.get(&place).map(|found| found.version.id);
            // A version isn't there either if there is nothing
            if matches!(expected, Expected::Version(id) if found != Some(id)) {
                return Ok(Deleted::Unexpected);
            }
            if found.is_none() {
                return Ok(Deleted::Nothing);
            }
            state.records.remove(&place);
            state.tell(place.1, &KeyChange::Delete { key: place.0.clone() });
            Ok(Deleted::Done)
        };
        self.write(false, delete).await
    }

    async fn delete_range(&self, start: &str, end: &str, partition: Option<&str>) -> Result<(), Error> {
        let (order, asked) = (self.namespace.order, partition.map(shard_of));
        let parts = around_hidden(order, start, end);
        let delete = move |state: &mut State| {
            for (start, end) in parts.clone() {
                state.records.retain(|(key, shard), _| {
                    let is_in = order.compare(key, &start).is_ge()
                        && (end.is_empty() || order.compare(key, &end).is_lt())
                        && asked.is_none_or(|asked| asked == *shard);
                    !is_in
                });
                let end = Some(end).filter(|end| !end.is_empty());
                let change = KeyChange::DeleteRange { start, end };
                (0..SHARDS).filter(|shard| asked.is_none_or(|asked| asked == *shard)).for_each(|shard| {
                    state.tell(shard, &change);
                });
            }
            Ok(())
        };
        self.write(false, delete).await
    }

    async fn list(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<String, Error>>, Error> {
        let found = self.scan(start, end, place).await?;
        Ok(found.map(|found| found.map(|found| found.key)).boxed_local())
    }

    async fn scan(
        &self,
        start: &str,
        end: &str,
        place: &KeyPlace,
    ) -> Result<LocalBoxStream<'static, Result<KeyRecord, Error>>, Error> {
        wait_a_turn().await;
        let state = self.reach()?;
        let shards = self.namespace.range(&state, start, end, place).into_iter();
        let mut shards: Vec<_> = shards.map(|found| found.into_iter().peekable()).collect();
        let mut found = Vec::new();
        // The first ones that they have left are compared, as they come
        while let Some((_, shard)) = (0..shards.len())
            .filter_map(|shard| Some((shards[shard].peek()?.clone(), shard)))
            .min_by(|(a, _), (b, _)| self.namespace.compare(a, b))
        {
            found.extend(shards[shard].next());
        }
        found.retain(|found| start.starts_with(HIDDEN) || !found.key.starts_with(HIDDEN));
        Ok(stream::iter(found).map(Ok).boxed_local())
    }

    async fn changes(&self) -> Result<LocalBoxStream<'static, KeyChange>, Error> {
        let (sender, changes) = mpsc::unbounded();
        let mut state = self.reach()?;
        let skips = state.waiting.len();
        state.listeners.push(Listener { sender, skips });
        drop(state);
        Ok(changes.boxed_local())
    }

    async fn sequence(&self, key: &str, partition: &str) -> Result<LocalBoxStream<'static, String>, Error> {
        let (namespace, key, shard) = (self.namespace.clone(), key.to_owned(), shard_of(partition));
        // The last one, or this one if it is made of the key
        let last = move |only: Option<String>| {
            let state = namespace.lock();
            let is_asked = |found: &String| only.as_ref().is_none_or(|only| only == found);
            let made = state.records.keys().filter(|(found, on)| *on == shard && is_asked(found));
            made.filter_map(|(found, _)| Some((numbers(&key, found)?, found.clone())))
                .max()
                .map(|last| last.1)
        };
        let changes = self.changes().await?;
        // The one that is there at first, and again when nobody knows what has changed
        let there = stream::iter(last(None));
        let new = changes.filter_map(move |change| {
            std::future::ready(match change {
                KeyChange::Put { key, .. } => last(Some(key)),
                KeyChange::Missed => last(None),
                _ => None,
            })
        });
        Ok(there.chain(new).boxed_local())
    }

    async fn close(&self) -> Result<(), Error> {
        self.is_closed.store(true, Relaxed);
        self.end_session();
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/keys_memory.rs"]
mod tests;
