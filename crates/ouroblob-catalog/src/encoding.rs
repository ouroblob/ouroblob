//! The values of the records, in protobuf. The numbers of the fields are stored,
//! so they must never change.

use std::collections::BTreeMap;

use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use prost::Message;

use crate::BucketRecord;
use crate::Chunk;
use crate::Contents;
use crate::Error;
use crate::ObjectRecord;
use crate::PartRef;

#[derive(Clone, PartialEq, Message)]
struct StoredBucket {
    #[prost(bytes = "vec", tag = "1")]
    id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    created_ms: u64,
    #[prost(uint32, tag = "3")]
    replicas: u32,
    #[prost(bool, tag = "4")]
    deleting: bool,
}

#[derive(Clone, PartialEq, Message)]
struct StoredChunk {
    #[prost(uint64, tag = "1")]
    length: u64,
    #[prost(message, repeated, tag = "2")]
    offsets: Vec<StoredOffset>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredOffset {
    #[prost(uint64, tag = "1")]
    shelf: u64,
    #[prost(uint64, tag = "2")]
    volume: u64,
    #[prost(uint64, tag = "3")]
    position: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredObject {
    #[prost(bytes = "vec", tag = "1")]
    id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    created_ms: u64,
    #[prost(uint64, tag = "3")]
    size: u64,
    #[prost(string, tag = "4")]
    etag: String,
    #[prost(btree_map = "string, string", tag = "5")]
    headers: BTreeMap<String, String>,
    #[prost(btree_map = "string, string", tag = "6")]
    metadata: BTreeMap<String, String>,
    #[prost(message, repeated, tag = "7")]
    chunks: Vec<StoredChunk>,
    /// Empty if the object isn't from an upload.
    #[prost(bytes = "vec", tag = "8")]
    upload: Vec<u8>,
    #[prost(message, repeated, tag = "9")]
    parts: Vec<StoredPartRef>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPartRef {
    #[prost(uint32, tag = "1")]
    number: u32,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(string, tag = "3")]
    etag: String,
}

/// All that the record of a bucket has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bucket {
    pub(crate) record: BucketRecord,
    /// Whether somebody is about to delete it, unless something is written into it.
    pub(crate) deleting: bool,
}

fn invalid(key: &str, reason: impl Into<String>) -> Error {
    ouroblob_meta::Error::Invalid { key: key.to_owned(), reason: reason.into() }.into()
}

fn decode<M: Message + Default>(key: &str, value: &[u8]) -> Result<M, Error> {
    M::decode(value).map_err(|error| invalid(key, error.to_string()))
}

fn id(key: &str, bytes: &[u8]) -> Result<Uuid, Error> {
    Uuid::from_slice(bytes).map_err(|_| invalid(key, "it has an id without 16 bytes"))
}

/// Reads an id that is empty if there is none.
fn optional_id(key: &str, bytes: &[u8]) -> Result<Option<Uuid>, Error> {
    if bytes.is_empty() { Ok(None) } else { id(key, bytes).map(Some) }
}

fn from_chunks(chunks: &[Chunk]) -> Vec<StoredChunk> {
    let offset = |offset: &Offset| StoredOffset {
        shelf: offset.shelf.get(),
        volume: offset.volume.get(),
        position: offset.position,
    };
    let chunk = |chunk: &Chunk| StoredChunk {
        length: chunk.length,
        offsets: chunk.offsets.iter().map(offset).collect(),
    };
    chunks.iter().map(chunk).collect()
}

fn to_chunks(chunks: Vec<StoredChunk>) -> Vec<Chunk> {
    let offset = |offset: StoredOffset| Offset {
        shelf: ShelfId::new(offset.shelf),
        volume: VolumeId::new(offset.volume),
        position: offset.position,
    };
    let chunk = |chunk: StoredChunk| Chunk {
        length: chunk.length,
        offsets: chunk.offsets.into_iter().map(offset).collect(),
    };
    chunks.into_iter().map(chunk).collect()
}

pub(crate) fn encode_bucket(bucket: &Bucket) -> Vec<u8> {
    let Bucket { record, deleting } = bucket;
    StoredBucket {
        id: record.id.into(),
        created_ms: record.created_ms,
        replicas: record.replicas,
        deleting: *deleting,
    }
    .encode_to_vec()
}

pub(crate) fn decode_bucket(key: &str, value: &[u8]) -> Result<Bucket, Error> {
    let bucket: StoredBucket = decode(key, value)?;
    let record =
        BucketRecord { id: id(key, &bucket.id)?, created_ms: bucket.created_ms, replicas: bucket.replicas };
    Ok(Bucket { record, deleting: bucket.deleting })
}

pub(crate) fn encode_object(object: &ObjectRecord) -> Vec<u8> {
    let (chunks, upload, parts) = match &object.contents {
        Contents::Chunks(chunks) => (from_chunks(chunks), Vec::new(), Vec::new()),
        Contents::Parts { upload, parts } => {
            let part = |part: &PartRef| StoredPartRef {
                number: part.number,
                size: part.size,
                etag: part.etag.clone(),
            };
            (Vec::new(), (*upload).into(), parts.iter().map(part).collect())
        }
    };
    StoredObject {
        id: object.id.into(),
        created_ms: object.created_ms,
        size: object.size,
        etag: object.etag.clone(),
        headers: object.headers.clone(),
        metadata: object.metadata.clone(),
        chunks,
        upload,
        parts,
    }
    .encode_to_vec()
}

pub(crate) fn decode_object(key: &str, value: &[u8]) -> Result<ObjectRecord, Error> {
    let object: StoredObject = decode(key, value)?;
    let part = |part: StoredPartRef| PartRef { number: part.number, size: part.size, etag: part.etag };
    let contents = match optional_id(key, &object.upload)? {
        Some(upload) => Contents::Parts { upload, parts: object.parts.into_iter().map(part).collect() },
        None => Contents::Chunks(to_chunks(object.chunks)),
    };
    Ok(ObjectRecord {
        id: id(key, &object.id)?,
        created_ms: object.created_ms,
        size: object.size,
        etag: object.etag,
        headers: object.headers,
        metadata: object.metadata,
        contents,
    })
}
