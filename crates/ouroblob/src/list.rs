use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::TryFutureExt;
use futures_util::TryStreamExt;
use futures_util::stream::LocalBoxStream;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;

use crate::GetResult;
use crate::Ouroblob;
use crate::Record;
use crate::Result;

/// The keys of a range: see [`Ouroblob::list`].
pub type List = Walk<String>;
/// The values of a range: see [`Ouroblob::scan`].
pub type Scan = Walk<GetResult>;

/// Goes through a range of keys, as a stream of `T`. Nothing happens before it is polled.
#[must_use = "nothing happens before it is polled"]
pub struct Walk<T> {
    ouroblob: Ouroblob,
    start: String,
    end: String,
    place: KeyPlace,
    limit: usize,
    /// Once it was polled.
    found: Option<LocalBoxStream<'static, Result<T>>>,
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
}

/// What a [`Walk`] can find.
trait Found: Sized {
    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>>;
}

impl Found for String {
    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>> {
        let (keys, start, end) = (walk.ouroblob.0.keys.clone(), walk.start.clone(), walk.end.clone());
        let place = walk.place.clone();
        async move { keys.list(&start, &end, &place).await }.try_flatten_stream().err_into().boxed_local()
    }
}

impl Found for GetResult {
    fn open(walk: &Walk<Self>) -> LocalBoxStream<'static, Result<Self>> {
        let (ouroblob, start, end) = (walk.ouroblob.clone(), walk.start.clone(), walk.end.clone());
        let place = walk.place.clone();
        let keys = ouroblob.0.keys.clone();
        let found = async move { keys.scan(&start, &end, &place).await }.try_flatten_stream();
        let read = move |found| {
            let (record, value) = Record::read(found?)?;
            let value = ouroblob.0.value_read(value, 0..record.size);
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
            self.found = Some(T::open(&self));
        }
        let found = self.found.as_mut().expect("it was opened above");
        let next = std::task::ready!(found.poll_next_unpin(cx));
        self.limit = if matches!(next, Some(Ok(_))) { self.limit - 1 } else { 0 };
        Poll::Ready(next)
    }
}
