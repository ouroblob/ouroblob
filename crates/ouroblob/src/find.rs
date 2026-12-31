use std::collections::VecDeque;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Bound;
use std::ops::Range;
use std::ops::RangeBounds;

use futures_util::FutureExt;
use futures_util::TryFutureExt;
use futures_util::TryStreamExt;
use futures_util::future::LocalBoxFuture;
use futures_util::stream;
use ouroblob_catalog::Pieces;
use ouroblob_catalog::Read;
use ouroblob_catalog::ValueRecord;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;
use ouroblob_meta::Nearest;

use crate::Error;
use crate::GetResult;
use crate::Ouroblob;
use crate::Record;
use crate::Result;
use crate::ValueStream;
use crate::object_reader::ChunkSource;
use crate::object_reader::DataReader;
use crate::ouroblob::Inner;
use crate::ouroblob::check_index;
use crate::ouroblob::check_key;

/// Finds a value: see [`Ouroblob::get`].
pub type Get = Find<GetResult>;
/// Finds what is known about a value: see [`Ouroblob::head`].
pub type Head = Find<Record>;

/// Finds `T` under a key. Nothing happens before it is awaited.
#[must_use = "nothing happens before it is awaited"]
pub struct Find<T> {
    ouroblob: Ouroblob,
    key: String,
    nearest: Nearest,
    place: KeyPlace,
    is_fresh: bool,
    range: (Bound<u64>, Bound<u64>),
    _found: PhantomData<T>,
}

impl<T> fmt::Debug for Find<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Find").field("key", &self.key).finish_non_exhaustive()
    }
}

impl<T> Find<T> {
    pub(crate) fn new(ouroblob: Ouroblob, key: String) -> Self {
        let (nearest, place) = Default::default();
        let range = (Bound::Unbounded, Bound::Unbounded);
        Self { ouroblob, key, nearest, place, is_fresh: false, range, _found: PhantomData }
    }

    /// Asks Oxia in any case. Otherwise, what others have written is seen some milliseconds later.
    pub fn fresh(self) -> Self {
        Self { is_fresh: true, ..self }
    }

    /// Finds the key, or the last one before it, in the order of the namespace: see
    /// [`Ouroblob::list`]. It can be any key, also one of somebody else, so compare it with what it
    /// must begin with.
    pub fn at_or_before(self) -> Self {
        Self { nearest: Nearest::AtOrBefore, ..self }
    }

    /// Finds the last key before this one: see [`at_or_before`](Self::at_or_before).
    pub fn before(self) -> Self {
        Self { nearest: Nearest::Before, ..self }
    }

    /// Finds the key, or the first one after it: see [`at_or_before`](Self::at_or_before).
    pub fn at_or_after(self) -> Self {
        Self { nearest: Nearest::AtOrAfter, ..self }
    }

    /// Finds the first key after this one: see [`at_or_before`](Self::at_or_before).
    pub fn after(self) -> Self {
        Self { nearest: Nearest::After, ..self }
    }

    /// Looks for the key in the index with this name: see [`Put::index`](crate::Put::index).
    pub fn by_index(mut self, name: impl Into<String>) -> Self {
        self.place.index = Some(name.into());
        self
    }

    /// Looks where the keys of this partition are, and nowhere else.
    pub fn partition(mut self, partition: impl Into<String>) -> Self {
        self.place.partition = Some(partition.into());
        self
    }

    async fn find(&self) -> Result<Option<(Record, ValueRecord)>> {
        let Self { ouroblob, key, nearest, place, is_fresh, .. } = self;
        let keys = &ouroblob.0.keys;
        place.index.iter().try_for_each(|name| check_index(name))?;
        let found = if *nearest == Nearest::Equal && place.index.is_none() {
            check_key(key)?;
            match is_fresh {
                false => keys.get_cached(key, place.partition.as_deref()).await?,
                true => keys.get(key, *nearest, place).await?,
            }
        } else {
            keys.get(key, *nearest, place).await?
        };
        found.map(Record::read).transpose()
    }
}

impl Find<GetResult> {
    /// Only reads these bytes of the value, or fewer if it is shorter.
    pub fn range(self, bytes: impl RangeBounds<u64>) -> Self {
        Self { range: (bytes.start_bound().cloned(), bytes.end_bound().cloned()), ..self }
    }
}

impl IntoFuture for Find<Record> {
    type Output = Result<Option<Record>>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        async move { Ok(self.find().await?.map(|(record, _)| record)) }.boxed_local()
    }
}

impl IntoFuture for Find<GetResult> {
    type Output = Result<Option<GetResult>>;
    type IntoFuture = LocalBoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let find = async move {
            let Some((record, value)) = self.find().await? else { return Ok(None) };
            let start = match self.range.0 {
                Bound::Included(start) => start,
                Bound::Excluded(before) => before.saturating_add(1),
                Bound::Unbounded => 0,
            };
            let end = match self.range.1 {
                Bound::Included(last) => last.saturating_add(1),
                Bound::Excluded(end) => end,
                Bound::Unbounded => u64::MAX,
            };
            let end = end.min(record.size);
            let value = self.ouroblob.record_read(&record, value, start.min(end)..end);
            Ok(Some(GetResult { record, value }))
        };
        find.boxed_local()
    }
}

impl Ouroblob {
    /// Reads these bytes of a value that was found. If its data is gone although the key still has
    /// this version, it isn't [`Error::Gone`]: reading the key again wouldn't help.
    pub(crate) fn record_read(&self, record: &Record, value: ValueRecord, range: Range<u64>) -> ValueStream {
        let (keys, key, version) = (self.0.keys.clone(), record.key.clone(), record.version.id);
        let place = KeyPlace { partition: value.partition.clone(), index: None };
        let size = range.end - range.start;
        let pieces = self.0.value_read(value, range).or_else(move |error| {
            let (keys, key, place) = (keys.clone(), key.clone(), place.clone());
            async move {
                if let Error::Gone = error
                    && let Ok(Some(found)) = keys.get(&key, Nearest::Equal, &place).await
                    && found.version.id == version
                {
                    return Err(Error::Unavailable(format!("no copy of the data of {key:?} can be found")));
                }
                Err(error)
            }
        });
        ValueStream::new(size, pieces)
    }
}

impl Inner {
    /// Reads these bytes of a value, which has them. Nothing happens before it is polled.
    pub(crate) fn value_read(&self, value: ValueRecord, range: Range<u64>) -> ValueStream {
        let client = self.client.clone();
        let size = range.end - range.start;
        let open = async move {
            let (mut parts, mut end) = (VecDeque::new(), 0);
            for piece in value.pieces {
                let start = end;
                end += piece.size;
                let (first, last) = (range.start.max(start), range.end.min(end));
                if first >= last {
                    continue;
                }
                let extents = match client.catalog.piece_known(piece.id) {
                    Some(record) => record.extents,
                    None if piece.extents.is_empty() => {
                        let record = client.catalog.piece_get(piece.id, Read::Cached).await?;
                        record.ok_or(Error::Gone)?.extents
                    }
                    None => piece.extents.clone(),
                };
                if extents.iter().map(|extent| extent.size).sum::<u64>() != piece.size {
                    let reason = format!("the record of piece {} has another size than the piece", piece.id);
                    return Err(Error::Unreadable { key: None, reason });
                }
                let source = ChunkSource::Piece { id: piece.id, first: piece.extents };
                parts.push_back((source, extents, first - start..last - start));
            }
            let reader = DataReader::new(client, parts);
            Ok(stream::try_unfold(reader, async |mut reader| {
                Ok(reader.read().await?.map(|bytes| (bytes, reader)))
            }))
        };
        ValueStream::new(size, open.try_flatten_stream())
    }
}
