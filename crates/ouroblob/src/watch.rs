use std::fmt;
use std::future::pending;
use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use compio::time::sleep;
use futures_util::FutureExt;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryFutureExt;
use futures_util::future::Either;
use futures_util::future::LocalBoxFuture;
use futures_util::future::ready;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::FuturesOrdered;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::after;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::HIDDEN;
use ouroblob_meta::KeyChange;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::KeyRecord;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;

use crate::Ouroblob;
use crate::Record;
use crate::Result;
use crate::Version;
use crate::ouroblob::UserKeys;

/// How many changes to look up at once.
const LOOKUPS: usize = 32;
/// How long to wait after Oxia has failed.
const PAUSE: Duration = Duration::from_secs(1);

/// What has happened to a key.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// It was written. If that has happened several times, only the last one is sure to come.
    Put {
        /// The key.
        key: String,
        /// The new version.
        version: Version,
        /// How many bytes the value has.
        size: u64,
    },
    /// It was deleted.
    Delete {
        /// The key.
        key: String,
    },
    /// All keys from `start` to before `end` were deleted, or all from `start` on if `end` is empty.
    /// It can come several times, also late, so a [`Put`](Self::Put) follows for each key that is
    /// there.
    DeleteRange {
        /// The first key.
        start: String,
        /// The end.
        end: String,
    },
    /// All that was there at the start has come: see [`Watch::with_current`].
    Current,
    /// Some changes were lost, as the client was away for too long. Whoever keeps something has to
    /// read it again.
    Missed,
}

/// Tells what happens to keys: see [`Ouroblob::watch`]. Nothing happens before it is awaited.
#[must_use = "nothing happens before it is awaited"]
#[derive(Debug)]
pub struct Watch {
    ouroblob: Ouroblob,
    key: String,
    is_prefix: bool,
    with_current: bool,
}

/// What happens to keys, as a stream. It ends once the client is closed.
pub struct Events(LocalBoxStream<'static, Event>);

impl fmt::Debug for Events {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Events")
    }
}

impl Stream for Events {
    type Item = Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        self.0.poll_next_unpin(cx)
    }
}

/// The keys that are watched.
#[derive(Clone)]
struct Scope {
    key: String,
    is_prefix: bool,
    order: KeyOrder,
}

impl Watch {
    pub(crate) fn new(ouroblob: Ouroblob, key: String) -> Self {
        Self { ouroblob, key, is_prefix: false, with_current: false }
    }

    /// Watches all keys that start like this.
    pub fn prefix(self) -> Self {
        Self { is_prefix: true, ..self }
    }

    /// Begins with a [`Put`](Event::Put) for each key that is there, and then
    /// [`Current`](Event::Current). No change is missed between them, but some can come twice.
    pub fn with_current(self) -> Self {
        Self { with_current: true, ..self }
    }

    async fn run(self) -> Result<Events> {
        let Self { ouroblob, key, is_prefix, with_current } = self;
        let keys = ouroblob.0.keys.clone();
        let scope = Scope { key, is_prefix, order: keys.order() };
        // Before it looks what is there. It returns once all shards listen
        let changes = keys.changes().await?.fuse().boxed_local();
        let current = with_current.then(|| {
            let (start, end) = scope.range();
            let there = there(keys.clone(), scope.clone(), start, end);
            there.chain(stream::iter([Ok(Event::Current)]))
        });
        let (lookups, range, there) = Default::default();
        let watcher = Watcher { keys, scope, changes, lookups, range, there };
        let events = stream::try_unfold(watcher, async |mut watcher| {
            Ok(watcher.next().await?.map(|event| (event, watcher)))
        });
        // Once the client is closed, it only ends
        let events = stream::iter(current)
            .flatten()
            .chain(events)
            .map(Result::ok)
            .take_while(|event| ready(event.is_some()));
        Ok(Events(events.filter_map(ready).boxed_local()))
    }
}

impl IntoFuture for Watch {
    type Output = Result<Events>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        self.run().boxed_local()
    }
}

impl Scope {
    /// Returns a range that has all the keys, and maybe others. An empty end is none.
    fn range(&self) -> (String, String) {
        let end = match (self.is_prefix, self.order) {
            (false, _) => format!("{}\0", self.key),
            (true, KeyOrder::Natural) => after(&self.key),
            // Those with more / come after many others
            (true, KeyOrder::Hierarchical) => String::new(),
        };
        (self.key.clone(), end)
    }

    fn has_key(&self, key: &str) -> bool {
        let is_in = if self.is_prefix { key.starts_with(&self.key) } else { key == self.key };
        is_in && !key.starts_with(HIDDEN)
    }

    fn has(&self, change: &KeyChange) -> bool {
        match change {
            KeyChange::Put { key, .. } | KeyChange::Delete { key } => self.has_key(key),
            KeyChange::DeleteRange { start, end } => {
                let (first, last) = self.range();
                let is_before = |a: &str, b: &str| self.order.compare(a, b).is_lt();
                end.as_ref().is_none_or(|end| is_before(&first, end))
                    && (last.is_empty() || is_before(start, &last))
            }
            KeyChange::Missed => true,
        }
    }
}

/// Turns what Oxia tells into events.
struct Watcher {
    keys: UserKeys,
    scope: Scope,
    changes: LocalBoxStream<'static, KeyChange>,
    /// The changes that are being looked up, in order.
    lookups: FuturesOrdered<LocalBoxFuture<'static, Result<Option<Event>, Closed>>>,
    /// A range that was deleted, which waits for those before it.
    range: Option<(String, String)>,
    /// What is still there in the range that was told last. What comes after that is only looked up
    /// once all of this is told, or it could be older.
    there: Option<LocalBoxStream<'static, Result<Event, Closed>>>,
}

/// The client is closed, so nothing more will come.
struct Closed;

impl Watcher {
    /// Returns the next event, or nothing once no more can come.
    async fn next(&mut self) -> Result<Option<Event>, Closed> {
        loop {
            if let Some(there) = &mut self.there {
                if let Some(event) = there.next().await {
                    return event.map(Some);
                }
                self.there = None;
            }
            if self.lookups.is_empty()
                && let Some((start, end)) = self.range.take()
            {
                // Each shard tells it for itself, and others may have told already what was written
                // since. So what is there follows it
                let is_before = |a: &str, b: &str| self.scope.order.compare(a, b).is_lt();
                let (first, last) = self.scope.range();
                let from = if is_before(&start, &first) { first } else { start.clone() };
                let is_last = end.is_empty() || !last.is_empty() && is_before(&last, &end);
                let to = if is_last { last } else { end.clone() };
                self.there = Some(there(self.keys.clone(), self.scope.clone(), from, to).boxed_local());
                return Ok(Some(Event::DeleteRange { start, end }));
            }
            let has_room = self.range.is_none() && self.lookups.len() < LOOKUPS;
            let change = if self.lookups.is_empty() {
                self.changes.next().await
            } else {
                let more = async { if has_room { self.changes.next().await } else { pending().await } };
                match select(self.lookups.next(), pin!(more)).await {
                    Either::Left((event, _)) => match event.expect("there is one")? {
                        Some(event) => return Ok(Some(event)),
                        None => continue,
                    },
                    Either::Right((change, _)) => change,
                }
            };
            let Some(change) = change else {
                // What is left is still told
                while let Some(event) = self.lookups.next().await {
                    if let Some(event) = event? {
                        return Ok(Some(event));
                    }
                }
                return Ok(None);
            };
            if !self.scope.has(&change) {
                continue;
            }
            let event = match change {
                KeyChange::Put { key, version } => look_up(self.keys.clone(), key, version).boxed_local(),
                KeyChange::Delete { key } => ready(Ok(Some(Event::Delete { key }))).boxed_local(),
                KeyChange::Missed => ready(Ok(Some(Event::Missed))).boxed_local(),
                KeyChange::DeleteRange { start, end } => {
                    self.range = Some((start, end.unwrap_or_default()));
                    continue;
                }
            };
            self.lookups.push_back(event);
        }
    }
}

/// Waits before Oxia is asked again, unless that is of no use.
async fn pause(error: MetaError) -> Result<(), Closed> {
    if let MetaError::Closed = error {
        return Err(Closed);
    }
    tracing::warn!(%error, "a watcher can't read what has changed, and tries again");
    sleep(PAUSE).await;
    Ok(())
}

/// Tells the watched keys that are there from `start` to before `end`, and begins again if that
/// fails.
fn there(
    keys: UserKeys,
    scope: Scope,
    start: String,
    end: String,
) -> impl Stream<Item = Result<Event, Closed>> {
    let scan = move || {
        let (keys, start, end) = (keys.clone(), start.clone(), end.clone());
        async move { keys.scan(&start, &end, &KeyPlace::default()).await }.try_flatten_stream().boxed_local()
    };
    stream::try_unfold(scan(), move |mut found| {
        let (scan, scope) = (scan.clone(), scope.clone());
        async move {
            loop {
                match found.next().await {
                    None => return Ok(None),
                    Some(Ok(record)) if !scope.has_key(&record.key) => {}
                    Some(Ok(record)) => {
                        if let Some(event) = put_event(record) {
                            return Ok(Some((event, found)));
                        }
                    }
                    Some(Err(error)) => {
                        pause(error).await?;
                        found = scan();
                    }
                }
            }
        }
    })
}

/// Looks up what has this version of a key, as Oxia only tells its id. If there is a newer one,
/// that is told next.
async fn look_up(keys: UserKeys, key: String, id: i64) -> Result<Option<Event>, Closed> {
    let look = async || {
        let place = KeyPlace::default();
        let found = keys.get(&key, Nearest::Equal, &place).await?;
        if found.as_ref().is_some_and(|found| found.version.id == id) {
            return Ok::<_, MetaError>(found);
        }
        // It may have a partition, which Oxia doesn't tell either
        let mut found = keys.scan(&key, &format!("{key}\0"), &place).await?;
        while let Some(record) = found.next().await.transpose()? {
            if record.key == key && record.version.id == id {
                return Ok(Some(record));
            }
        }
        Ok(None)
    };
    loop {
        match look().await {
            Ok(found) => return Ok(found.and_then(put_event)),
            Err(error) => pause(error).await?,
        }
    }
}

/// Nothing for what isn't from ouroblob.
fn put_event(found: KeyRecord) -> Option<Event> {
    let (Record { key, version, size, .. }, _) = Record::read(found).ok()?;
    Some(Event::Put { key, version, size })
}
