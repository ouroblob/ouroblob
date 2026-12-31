use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;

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

/// A namespace of users in memory, for tests. Clones are the same one.
#[derive(Clone, Debug)]
pub struct MemoryNamespace {
    order: KeyOrder,
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    /// By the key and what it is kept together by: its partition, or the key itself.
    records: BTreeMap<(String, String), Record>,
    writes: i64,
    sessions: i64,
    is_away: bool,
    listeners: Vec<mpsc::UnboundedSender<KeyChange>>,
}

#[derive(Clone, Debug)]
struct Record {
    put: KeyPut,
    version: KeyVersion,
}

/// The keys of a [`MemoryNamespace`], as one process sees them.
#[derive(Clone, Debug)]
pub struct MemoryKeys {
    namespace: MemoryNamespace,
    session: i64,
    identity: String,
}

impl MemoryNamespace {
    /// Makes one without keys.
    pub fn new(order: KeyOrder) -> Self {
        Self { order, state: Arc::default() }
    }

    /// Connects a process, which has a session of its own.
    pub fn connect(&self, identity: &str) -> MemoryKeys {
        let mut state = self.lock();
        state.sessions += 1;
        MemoryKeys { namespace: self.clone(), session: state.sessions, identity: identity.to_owned() }
    }

    /// Makes every operation fail, or work again, as when the store can't be reached.
    pub fn set_away(&self, is_away: bool) {
        self.lock().is_away = is_away;
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Like [`lock`](Self::lock), unless it is away.
    fn reach(&self) -> Result<MutexGuard<'_, State>, Error> {
        let state = self.lock();
        if state.is_away { Err(Error::Unreachable("the test says so".into())) } else { Ok(state) }
    }

    /// Returns all records from `start` to before `end` in their order, with the key that they
    /// have in the index, if one is asked for.
    fn range(&self, state: &State, start: &str, end: &str, place: &KeyPlace) -> Vec<KeyRecord> {
        let of_partition = state
            .records
            .iter()
            .filter(|((_, beside), _)| place.partition.as_ref().is_none_or(|it| it == beside));
        let mut found: Vec<_> = of_partition
            .flat_map(|((key, _), record)| {
                let names: Vec<_> = match &place.index {
                    None => vec![None],
                    Some(index) => {
                        let indexes = record.put.indexes.iter().filter(|(name, _)| name == index);
                        indexes.map(|(_, key)| Some(key.clone())).collect()
                    }
                };
                names.into_iter().map(move |index_key| KeyRecord {
                    key: key.clone(),
                    value: record.put.value.clone(),
                    version: record.version.clone(),
                    index_key,
                })
            })
            .collect();
        let sorted_by = |found: &KeyRecord| found.index_key.clone().unwrap_or_else(|| found.key.clone());
        found.retain(|found| {
            let by = sorted_by(found);
            self.order.compare(&by, start).is_ge() && (end.is_empty() || self.order.compare(&by, end).is_lt())
        });
        found.sort_by(|a, b| {
            let by_index = self.order.compare(&sorted_by(a), &sorted_by(b));
            by_index.then_with(|| self.order.compare(&a.key, &b.key))
        });
        found
    }
}

impl State {
    fn tell(&mut self, change: &KeyChange) {
        self.listeners.retain(|listener| listener.unbounded_send(change.clone()).is_ok());
    }
}

impl MemoryKeys {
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
            state.tell(&KeyChange::Delete { key: place.0 });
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

    async fn put(&self, mut put: KeyPut) -> Result<Option<(String, KeyVersion)>, Error> {
        let mut state = self.namespace.reach()?;
        let beside = put.partition.clone().unwrap_or_else(|| put.key.clone());
        if !put.steps.is_empty() {
            let is_allowed = put.partition.is_some() && put.expected == Expected::Any && put.steps[0] > 0;
            if !is_allowed {
                return Err(Error::Store("steps need a partition, no condition, and more than 0".into()));
            }
            let same = state.records.keys().filter(|(_, other)| *other == beside);
            let last = same.filter_map(|(key, _)| numbers(&put.key, key)).max().unwrap_or_default();
            for (index, step) in put.steps.iter().enumerate() {
                let next = last.get(index).copied().unwrap_or_default() + step;
                put.key += &format!("-{next:020}");
            }
        }
        let place = (put.key.clone(), beside);
        let old = state.records.get(&place).map(|record| record.version.clone());
        let is_expected = match put.expected {
            Expected::Any => true,
            Expected::Absent => old.is_none(),
            Expected::Version(id) => old.as_ref().is_some_and(|old| old.id == id),
        };
        if !is_expected {
            return Ok(None);
        }
        state.writes += 1;
        let modified_ms = now_ms();
        let version = KeyVersion {
            id: state.writes,
            modifications: old.as_ref().map_or(0, |old| old.modifications + 1),
            created_ms: old.map_or(modified_ms, |old| old.created_ms),
            modified_ms,
            session: put.is_ephemeral.then_some(self.session),
            identity: put.is_ephemeral.then(|| self.identity.clone()),
        };
        let key = put.key.clone();
        state.records.insert(place, Record { put, version: version.clone() });
        state.tell(&KeyChange::Put { key: key.clone(), version: version.id });
        Ok(Some((key, version)))
    }

    async fn get(&self, key: &str, nearest: Nearest, place: &KeyPlace) -> Result<Option<KeyRecord>, Error> {
        let state = self.namespace.reach()?;
        let (order, no_index) = (self.namespace.order, place.index.is_none());
        let mut place = place.clone();
        if nearest == Nearest::Equal && no_index {
            // It is only looked for where it would be
            place.partition.get_or_insert_with(|| key.to_owned());
        }
        let mut found = self.namespace.range(&state, "", "", &place);
        found.retain(|found| {
            let is_shown = !found.key.starts_with(HIDDEN) || key.starts_with(HIDDEN) || !no_index;
            let compared = order.compare(found.index_key.as_deref().unwrap_or(&found.key), key);
            is_shown
                && match nearest {
                    Nearest::Equal => compared.is_eq(),
                    Nearest::AtOrBefore => compared.is_le(),
                    Nearest::AtOrAfter => compared.is_ge(),
                    Nearest::Before => compared.is_lt(),
                    Nearest::After => compared.is_gt(),
                }
        });
        let is_last = matches!(nearest, Nearest::AtOrBefore | Nearest::Before);
        Ok(if is_last { found.pop() } else { found.into_iter().next() })
    }

    async fn delete(&self, key: &str, expected: Expected, partition: Option<&str>) -> Result<Deleted, Error> {
        let mut state = self.namespace.reach()?;
        let place = (key.to_owned(), partition.unwrap_or(key).to_owned());
        let Some(found) = state.records.get(&place) else { return Ok(Deleted::Nothing) };
        if matches!(expected, Expected::Version(id) if id != found.version.id) {
            return Ok(Deleted::Unexpected);
        }
        state.records.remove(&place);
        state.tell(&KeyChange::Delete { key: place.0 });
        Ok(Deleted::Done)
    }

    async fn delete_range(&self, start: &str, end: &str, partition: Option<&str>) -> Result<(), Error> {
        let mut state = self.namespace.reach()?;
        let order = self.namespace.order;
        for (start, end) in around_hidden(order, start, end) {
            state.records.retain(|(key, beside), _| {
                let is_in = order.compare(key, &start).is_ge()
                    && (end.is_empty() || order.compare(key, &end).is_lt())
                    && partition.is_none_or(|partition| partition == beside);
                !is_in
            });
            let end = Some(end).filter(|end| !end.is_empty());
            state.tell(&KeyChange::DeleteRange { start, end });
        }
        Ok(())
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
        let state = self.namespace.reach()?;
        let mut found = self.namespace.range(&state, start, end, place);
        found.retain(|found| start.starts_with(HIDDEN) || !found.key.starts_with(HIDDEN));
        Ok(stream::iter(found).map(Ok).boxed_local())
    }

    async fn changes(&self) -> Result<LocalBoxStream<'static, KeyChange>, Error> {
        let (sender, changes) = mpsc::unbounded();
        self.namespace.reach()?.listeners.push(sender);
        Ok(changes.boxed_local())
    }

    async fn sequence(&self, key: &str, partition: &str) -> Result<LocalBoxStream<'static, String>, Error> {
        let (namespace, key, partition) = (self.namespace.clone(), key.to_owned(), partition.to_owned());
        let last = move |change| {
            let KeyChange::Put { key: found, .. } = change else { return std::future::ready(None) };
            let is_one = numbers(&key, &found).is_some()
                && namespace.lock().records.contains_key(&(found.clone(), partition.clone()));
            std::future::ready(is_one.then_some(found))
        };
        Ok(self.changes().await?.filter_map(last).boxed_local())
    }

    async fn close(&self) -> Result<(), Error> {
        self.end_session();
        Ok(())
    }
}
