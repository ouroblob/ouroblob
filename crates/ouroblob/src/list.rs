use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryFutureExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;

use crate::GetResult;
use crate::Ouroblob;
use crate::Record;
use crate::Result;
use crate::ouroblob::check_index;

/// The keys of a range: see [`Ouroblob::list`].
pub type List = Walk<String>;
/// The values of a range: see [`Ouroblob::scan`].
pub type Scan = Walk<GetResult>;

/// Goes through a range of keys, as a stream of `T`. Nothing happens before it is polled.
#[must_use = "nothing happens before it is polled"]
pub struct Walk<T> {
    pub(crate) ouroblob: Ouroblob,
    pub(crate) start: String,
    pub(crate) end: String,
    pub(crate) place: KeyPlace,
    pub(crate) limit: usize,
    /// Once it was polled.
    pub(crate) found: Option<LocalBoxStream<'static, Result<T>>>,
}

impl<T> fmt::Debug for Walk<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Walk").field("start", &self.start).field("end", &self.end).finish_non_exhaustive()
    }
}

impl<T> Walk<T> {
    pub(crate) fn new(ouroblob: Ouroblob, start: String, end: String) -> Self {
        Self { ouroblob, start, end, place: KeyPlace::default(), limit: usize::MAX, found: None }
    }

    /// Ends after so many.
    pub fn limit(self, records: usize) -> Self {
        Self { limit: records, ..self }
    }

    /// Goes through the keys of the index with this name, in their order: see
    /// [`Put::index`](crate::Put::index).
    pub fn by_index(mut self, name: impl Into<String>) -> Self {
        self.place.index = Some(name.into());
        self
    }

    /// Only asks the server that has this partition. It can have keys of others, too.
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.place.partition = Some(partition.into());
        self
    }
}

/// What a [`Walk`] can find. Nobody else can name it.
pub trait Found: Sized + 'static {
    fn key(&self) -> &str;
    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>>;
}

impl Found for String {
    fn key(&self) -> &str {
        self
    }

    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>> {
        let (keys, start, end) = (walk.ouroblob.0.keys.clone(), walk.start.clone(), walk.end.clone());
        let place = walk.place.clone();
        async move { keys.list(&start, &end, &place).await }.try_flatten_stream().err_into().boxed_local()
    }
}

impl Found for GetResult {
    fn key(&self) -> &str {
        &self.record.key
    }

    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>> {
        let (ouroblob, start, end) = (walk.ouroblob.clone(), walk.start.clone(), walk.end.clone());
        let place = walk.place.clone();
        let keys = ouroblob.0.keys.clone();
        let found = async move { keys.scan(&start, &end, &place).await }.try_flatten_stream();
        let read = move |found| {
            let (record, value) = Record::read(found?)?;
            let value = ouroblob.record_read(&record, value, 0..record.size);
            Ok(GetResult { record, value })
        };
        found.map(read).boxed_local()
    }
}

impl<T: Found> Stream for Walk<T> {
    type Item = Result<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.limit == 0 {
            return Poll::Ready(None);
        }
        if self.found.is_none() {
            let is_fine = self.place.index.iter().try_for_each(|name| check_index(name));
            self.found = Some(match is_fine {
                Ok(()) => T::open(&self),
                Err(error) => stream::iter([Err(error)]).boxed_local(),
            });
        }
        let found = self.found.as_mut().expect("it was opened above");
        let next = std::task::ready!(found.poll_next_unpin(cx));
        self.limit = if matches!(next, Some(Ok(_))) { self.limit - 1 } else { 0 };
        Poll::Ready(next)
    }
}
