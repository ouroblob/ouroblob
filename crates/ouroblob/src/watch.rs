use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use compio::time::sleep;
use futures_util::FutureExt;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryFutureExt;
use futures_util::future::LocalBoxFuture;
use futures_util::future::ready;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_catalog::after;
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
    /// It can come several times.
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
        let changes = keys.changes().await?;
        let current = with_current.then(|| current(keys.clone(), scope.clone()));
        let is_wanted = move |change: &KeyChange| ready(scope.has(change));
        let events = changes.filter(is_wanted).map(move |change| event(keys.clone(), change));
        let events = events.buffered(LOOKUPS).filter_map(ready);
        Ok(Events(stream::iter(current).flatten().chain(events).boxed_local()))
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

/// Reads what is there now, and begins again if that fails.
fn current(keys: UserKeys, scope: Scope) -> impl Stream<Item = Event> {
    let range = scope.range();
    let scan = move || {
        let (keys, (start, end)) = (keys.clone(), range.clone());
        async move { keys.scan(&start, &end, &KeyPlace::default()).await }.try_flatten_stream().boxed_local()
    };
    stream::unfold(Some(scan()), move |found| {
        let (scan, scope) = (scan.clone(), scope.clone());
        async move {
            let mut found = found?;
            loop {
                match found.next().await {
                    None => return Some((Event::Current, None)),
                    Some(Ok(record)) if !scope.has_key(&record.key) => {}
                    Some(Ok(record)) => {
                        if let Some(event) = put_event(record) {
                            return Some((event, Some(found)));
                        }
                    }
                    Some(Err(_)) => {
                        sleep(PAUSE).await;
                        found = scan();
                    }
                }
            }
        }
    })
}

/// Oxia only tells the id of a new version. If there is a newer one, that is told next.
async fn event(keys: UserKeys, change: KeyChange) -> Option<Event> {
    let (key, id) = match change {
        KeyChange::Put { key, version } => (key, version),
        KeyChange::Delete { key } => return Some(Event::Delete { key }),
        KeyChange::DeleteRange { start, end } => {
            return Some(Event::DeleteRange { start, end: end.unwrap_or_default() });
        }
        KeyChange::Missed => return Some(Event::Missed),
    };
    let look = async || {
        let place = KeyPlace::default();
        let found = keys.get(&key, Nearest::Equal, &place).await?;
        if found.as_ref().is_some_and(|found| found.version.id == id) {
            return Ok::<_, ouroblob_meta::Error>(found);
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
            Ok(found) => return found.and_then(put_event),
            Err(_) => sleep(PAUSE).await,
        }
    }
}

/// Nothing for what isn't from ouroblob.
fn put_event(found: KeyRecord) -> Option<Event> {
    let (Record { key, version, size, .. }, _) = Record::read(found).ok()?;
    Some(Event::Put { key, version, size })
}
