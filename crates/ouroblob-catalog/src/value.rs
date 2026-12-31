//! What is stored under a key of a user, and where its data is.

use std::iter;
use std::slice;

use ouroblob_meta::keep_unknown;
use ouroblob_meta::read_record;
use ouroblob_meta::with_format;
use ouroblob_types::Uuid;
use prost::Message;

use crate::Chunk;
use crate::Error;
use crate::Headers;
use crate::encoding::StoredChunk;
use crate::encoding::from_chunks;
use crate::encoding::id;
use crate::encoding::invalid;
use crate::encoding::to_chunks;

/// The value of a key: what users say about it, and the pieces that its data is made of.
///
/// It is stored under the key itself, in the namespace of the user. Only users change it: where the
/// data is now is in the record of each piece, if there is one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ValueRecord {
    /// What the user says about it.
    pub attributes: Headers,
    /// Its data, in order. Also an empty value has one, which tells it from others.
    pub pieces: Vec<Piece>,
    /// The indexes that it is in, with its key in each. Oxia has them as well, but doesn't tell, and
    /// whoever writes the record again has to give all of them. That includes
    /// [`PIECES`](ouroblob_meta::PIECES).
    pub indexes: Vec<(String, String)>,
    /// The partition that the key was written with. Oxia doesn't tell that either, and whoever goes
    /// over all keys has to find each of them again.
    pub partition: Option<String>,
    /// Tells the write that has made this record from all others.
    pub write: Uuid,
    /// The writes whose records this one has replaced since the key was created, the last one first,
    /// but no more than eight. So a writer whose answer was lost can see whether it was there.
    pub replaced: Vec<Uuid>,
}

/// Some data of a value that was written at once. It never changes, but it can move.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    /// Tells it from all others.
    pub id: Uuid,
    /// The number of bytes.
    pub size: u64,
    /// Where it was first, in order. If it has a record of its own, only that counts. If there are
    /// too many for the record of a key, there are none here.
    pub extents: Vec<Extent>,
}

/// Some bytes of a chunk. The others can be of other pieces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Extent {
    /// The chunk.
    pub chunk: Chunk,
    /// Where they start in its data.
    pub start: u64,
    /// How many they are.
    pub size: u64,
}

impl From<Chunk> for Extent {
    /// All of the chunk.
    fn from(chunk: Chunk) -> Self {
        Self { start: 0, size: chunk.length, chunk }
    }
}

/// Where a piece is now, and which keys have it. It is stored in the namespace of the cluster, once
/// it isn't just as the record of the only key says.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PieceRecord {
    /// All its data, in order.
    pub extents: Vec<Extent>,
    /// The keys that may have it, besides the one that its chunks name. Whoever writes the record
    /// again keeps them.
    pub holders: Vec<Holder>,
}

/// A key that may have a piece.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holder {
    /// The id of its namespace.
    pub namespace: Uuid,
    /// The partition that it was written with.
    pub partition: Option<String>,
    /// The key.
    pub key: String,
    /// Whether it is still without the numbers that it got, as in
    /// [`ValueOwner`](crate::ValueOwner::is_numbered).
    pub is_numbered: bool,
}

impl PieceRecord {
    /// Returns what is stored. It takes the place of `old`, which is empty if there was none, and
    /// keeps what a newer version has added to that.
    pub fn encode(&self, old: &[u8]) -> Vec<u8> {
        let holder = |holder: &Holder| StoredHolder {
            namespace: holder.namespace.as_bytes().to_vec(),
            partition: holder.partition.clone(),
            key: holder.key.clone(),
            is_numbered: holder.is_numbered,
        };
        let piece = StoredPieceRecord {
            extents: from_extents(&self.extents),
            holders: self.holders.iter().map(holder).collect(),
        };
        with_format(keep_unknown::<StoredPieceRecord>(piece.encode_to_vec(), old), VALUE_FORMAT)
    }

    /// Reads what is stored about a piece.
    ///
    /// # Errors
    ///
    /// When it is damaged, or was written by a newer version.
    pub fn decode(key: &str, stored: &[u8]) -> Result<Self, Error> {
        let StoredPieceRecord { extents, holders } = read_record(key, stored)?;
        let holder = |holder: StoredHolder| {
            let StoredHolder { namespace, partition, key: name, is_numbered } = holder;
            Ok(Holder { namespace: id(key, &namespace)?, partition, key: name, is_numbered })
        };
        let holders = holders.into_iter().map(holder).collect::<Result<_, Error>>()?;
        let extents = to_extents(key, extents)?;
        total(key, extents.iter().map(|extent| extent.size))?;
        Ok(Self { extents, holders })
    }
}

/// Adds up sizes. Whoever has read a record can do so again without a look.
fn total(key: &str, mut sizes: impl Iterator<Item = u64>) -> Result<u64, Error> {
    let total = sizes.try_fold(0_u64, u64::checked_add);
    total.ok_or_else(|| invalid(key, "it has more bytes than there can be"))
}

fn from_extents(extents: &[Extent]) -> Vec<StoredExtent> {
    let extent = |Extent { chunk, start, size }: &Extent| {
        let is_whole = (*start, *size) == (0, chunk.length);
        let range = if is_whole { None } else { Some(StoredRange { start: *start, size: *size }) };
        StoredExtent { chunk: from_chunks(slice::from_ref(chunk)).pop(), range }
    };
    extents.iter().map(extent).collect()
}

fn to_extents(key: &str, extents: Vec<StoredExtent>) -> Result<Vec<Extent>, Error> {
    let extent = |StoredExtent { chunk, range }: StoredExtent| {
        let chunk = to_chunks(chunk.into_iter().collect()).pop();
        let chunk = chunk.ok_or_else(|| invalid(key, "it has a place without a chunk"))?;
        let Some(StoredRange { start, size }) = range else { return Ok(chunk.into()) };
        if start.checked_add(size).is_none_or(|end| end > chunk.length) {
            return Err(invalid(key, "it has a place that is outside of its chunk"));
        }
        Ok(Extent { chunk, start, size })
    };
    extents.into_iter().map(extent).collect()
}

/// How many writes a record remembers.
const MAX_REPLACED: usize = 8;

impl ValueRecord {
    /// Notes that this one replaces the record `before`.
    pub fn replace(&mut self, before: &Self) {
        self.replaced =
            iter::once(&before.write).chain(&before.replaced).copied().take(MAX_REPLACED).collect();
    }

    /// Returns the number of bytes in it.
    pub fn size(&self) -> u64 {
        self.pieces.iter().map(|piece| piece.size).sum()
    }

    /// Whether it has this piece.
    pub fn has(&self, piece: Uuid) -> bool {
        self.pieces.iter().any(|other| other.id == piece)
    }

    /// Returns what is stored. It takes the place of `old`, which is empty if there was none, and
    /// keeps what a newer version has added to that.
    pub fn encode(&self, old: &[u8]) -> Vec<u8> {
        let piece = |piece: &Piece| StoredPiece {
            id: piece.id.as_bytes().to_vec(),
            size: piece.size,
            extents: from_extents(&piece.extents),
        };
        let index = |(name, key): &(String, String)| StoredIndex { name: name.clone(), key: key.clone() };
        let value = StoredValue {
            attributes: self.attributes.clone(),
            pieces: self.pieces.iter().map(piece).collect(),
            indexes: self.indexes.iter().map(index).collect(),
            partition: self.partition.clone(),
            write: self.write.as_bytes().to_vec(),
            replaced: self.replaced.iter().map(|write| write.as_bytes().to_vec()).collect(),
        };
        with_format(keep_unknown::<StoredValue>(value.encode_to_vec(), old), VALUE_FORMAT)
    }

    /// Reads what is stored under a key.
    ///
    /// # Errors
    ///
    /// When it is damaged, is no value of ours, or was written by a newer version.
    pub fn decode(key: &str, stored: &[u8]) -> Result<Self, Error> {
        let StoredValue { attributes, pieces, indexes, partition, write, replaced } =
            read_record(key, stored)?;
        let piece = |piece: StoredPiece| {
            let (id, extents) = (id(key, &piece.id)?, to_extents(key, piece.extents)?);
            let found = total(key, extents.iter().map(|extent| extent.size))?;
            if !extents.is_empty() && found != piece.size {
                return Err(invalid(key, "it has a piece whose size isn't that of its data"));
            }
            Ok(Piece { id, size: piece.size, extents })
        };
        let pieces = pieces.into_iter().map(piece).collect::<Result<Vec<_>, Error>>()?;
        total(key, pieces.iter().map(|piece| piece.size))?;
        let indexes = indexes.into_iter().map(|index| (index.name, index.key)).collect();
        let write = id(key, &write)?;
        let replaced = replaced.iter().map(|write| id(key, write)).collect::<Result<_, _>>()?;
        Ok(Self { attributes, pieces, indexes, partition, write, replaced })
    }
}

/// The format of the records of values and pieces. No older version knows them.
pub(crate) const VALUE_FORMAT: u32 = 3;

/// The numbers of the fields must never change. None is one of those of an object, so that neither
/// is ever taken for the other.
#[derive(Clone, PartialEq, Message)]
struct StoredValue {
    #[prost(btree_map = "string, string", tag = "31")]
    attributes: Headers,
    #[prost(message, repeated, tag = "32")]
    pieces: Vec<StoredPiece>,
    #[prost(message, repeated, tag = "33")]
    indexes: Vec<StoredIndex>,
    #[prost(string, optional, tag = "34")]
    partition: Option<String>,
    #[prost(bytes = "vec", tag = "35")]
    write: Vec<u8>,
    #[prost(bytes = "vec", repeated, tag = "36")]
    replaced: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPiece {
    #[prost(bytes = "vec", tag = "1")]
    id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(message, repeated, tag = "3")]
    extents: Vec<StoredExtent>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredExtent {
    #[prost(message, optional, tag = "1")]
    chunk: Option<StoredChunk>,
    /// None is all of it.
    #[prost(message, optional, tag = "2")]
    range: Option<StoredRange>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredRange {
    #[prost(uint64, tag = "1")]
    start: u64,
    #[prost(uint64, tag = "2")]
    size: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPieceRecord {
    #[prost(message, repeated, tag = "31")]
    extents: Vec<StoredExtent>,
    #[prost(message, repeated, tag = "32")]
    holders: Vec<StoredHolder>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredHolder {
    #[prost(bytes = "vec", tag = "1")]
    namespace: Vec<u8>,
    #[prost(string, optional, tag = "2")]
    partition: Option<String>,
    #[prost(string, tag = "3")]
    key: String,
    #[prost(bool, tag = "4")]
    is_numbered: bool,
}

#[derive(Clone, PartialEq, Message)]
struct StoredIndex {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    key: String,
}

#[cfg(test)]
#[path = "tests/value.rs"]
mod tests;
