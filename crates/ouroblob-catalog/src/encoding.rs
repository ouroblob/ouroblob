//! The values of the records, in protobuf. The numbers of the fields are stored,
//! so they must never change.

use std::collections::BTreeMap;

use ouroblob_meta::keep_unknown;
use ouroblob_meta::read_record;
use ouroblob_meta::with_format;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use prost::Message;

use crate::BucketRecord;
use crate::Chunk;
use crate::Contents;
use crate::CorsRule;
use crate::Error;
use crate::ExpiryRule;
use crate::NewPart;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::PartRef;
use crate::UploadRecord;
use crate::key;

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
    #[prost(message, repeated, tag = "5")]
    cors: Vec<StoredCorsRule>,
    /// Empty if nobody has set them.
    #[prost(bytes = "vec", tag = "6")]
    cors_change: Vec<u8>,
    #[prost(message, repeated, tag = "7")]
    expiry: Vec<StoredExpiryRule>,
    /// Empty if nobody has set them.
    #[prost(bytes = "vec", tag = "8")]
    expiry_change: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredExpiryRule {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(bool, tag = "2")]
    is_enabled: bool,
    #[prost(string, tag = "3")]
    prefix: String,
    #[prost(btree_map = "string, string", tag = "4")]
    tags: BTreeMap<String, String>,
    #[prost(uint64, optional, tag = "5")]
    larger_than: Option<u64>,
    #[prost(uint64, optional, tag = "6")]
    smaller_than: Option<u64>,
    #[prost(uint32, optional, tag = "7")]
    object_days: Option<u32>,
    #[prost(uint32, optional, tag = "8")]
    upload_days: Option<u32>,
    #[prost(bool, tag = "9")]
    has_filter: bool,
}

#[derive(Clone, PartialEq, Message)]
struct StoredCorsRule {
    #[prost(string, optional, tag = "1")]
    id: Option<String>,
    #[prost(string, repeated, tag = "2")]
    origins: Vec<String>,
    #[prost(string, repeated, tag = "3")]
    methods: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    headers: Vec<String>,
    #[prost(string, repeated, tag = "5")]
    exposed: Vec<String>,
    #[prost(uint32, optional, tag = "6")]
    max_age: Option<u32>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct StoredChunk {
    #[prost(uint64, tag = "1")]
    length: u64,
    #[prost(message, repeated, tag = "2")]
    offsets: Vec<StoredOffset>,
    #[prost(fixed32, tag = "3")]
    crc32c: u32,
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
    #[prost(string, optional, tag = "10")]
    checksum: Option<String>,
    #[prost(btree_map = "string, string", tag = "11")]
    tags: BTreeMap<String, String>,
    /// Empty if the tags are those that it was written with.
    #[prost(bytes = "vec", tag = "12")]
    tagged: Vec<u8>,
    // Nothing has ever written 13
    /// Ids, one after the other.
    #[prost(bytes = "vec", tag = "14")]
    replaced: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPartRef {
    #[prost(uint32, tag = "1")]
    number: u32,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(string, tag = "3")]
    etag: String,
    #[prost(string, optional, tag = "4")]
    checksum: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredUpload {
    #[prost(uint64, tag = "1")]
    created_ms: u64,
    #[prost(btree_map = "string, string", tag = "2")]
    headers: BTreeMap<String, String>,
    #[prost(btree_map = "string, string", tag = "3")]
    metadata: BTreeMap<String, String>,
    /// Empty if nobody completes it, or if there was no object.
    #[prost(bytes = "vec", tag = "4")]
    over: Vec<u8>,
    /// 0 if nobody completes it.
    #[prost(uint64, tag = "5")]
    completing_ms: u64,
    /// 0 if nobody has aborted it.
    #[prost(uint64, tag = "6")]
    aborted_ms: u64,
    #[prost(btree_map = "string, string", tag = "7")]
    tags: BTreeMap<String, String>,
    /// Empty if nobody replaces or deletes an object from it.
    #[prost(bytes = "vec", tag = "8")]
    going: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPart {
    #[prost(string, tag = "1")]
    object: String,
    #[prost(message, repeated, tag = "2")]
    versions: Vec<StoredPartVersion>,
}

#[derive(Clone, PartialEq, Message)]
struct StoredPartVersion {
    #[prost(uint64, tag = "1")]
    created_ms: u64,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(string, tag = "3")]
    etag: String,
    #[prost(message, repeated, tag = "4")]
    chunks: Vec<StoredChunk>,
    #[prost(bool, tag = "5")]
    sealed: bool,
    #[prost(string, optional, tag = "6")]
    checksum: Option<String>,
}

/// All that the record of a bucket has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bucket {
    pub(crate) record: BucketRecord,
    /// Whether somebody is about to delete it, unless something is written into it.
    pub(crate) deleting: bool,
    /// Tells the last change of the rules for other origins from others, if there was one.
    pub(crate) cors_change: Option<Uuid>,
    /// The same for the rules by which things are deleted.
    pub(crate) expiry_change: Option<Uuid>,
}

/// All that the record of an upload has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StartedUpload {
    pub(crate) record: UploadRecord,
    /// Set while an object is made from it. For all others, the upload is over then.
    pub(crate) completing: Option<Completing>,
    /// When it was aborted after somebody had begun to complete it, in milliseconds since
    /// 1970. It stays for a while then, as the object may still be written.
    pub(crate) aborted_ms: Option<u64>,
    /// The object that was made from it, once that is about to be replaced or deleted. It is aborted
    /// then, too. An object with another id was written only after that one was gone.
    pub(crate) going: Option<Uuid>,
}

/// The first try to complete an upload. All later ones go on with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Completing {
    /// The object that was there and is to be replaced, if there was one. Once another
    /// one is there, the object from the upload may have been there before that.
    pub(crate) over: Option<Uuid>,
    /// When the last try began, in milliseconds since 1970.
    pub(crate) since_ms: u64,
}

/// All that the record of a part has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Part {
    /// The key of the object that it is for.
    pub(crate) object: String,
    /// The last one is that of the upload. Those before it are sealed.
    pub(crate) versions: Vec<PartVersion>,
}

/// What was written under the number of a part at one time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PartVersion {
    pub(crate) record: PartRecord,
    /// Whether an object may refer to it, so that it isn't replaced any more.
    pub(crate) sealed: bool,
}

pub(crate) fn invalid(key: &str, reason: impl Into<String>) -> Error {
    ouroblob_meta::Error::Invalid { key: key.to_owned(), reason: reason.into() }.into()
}

pub(crate) fn id(key: &str, bytes: &[u8]) -> Result<Uuid, Error> {
    Uuid::from_slice(bytes).map_err(|_| invalid(key, "it has an id without 16 bytes"))
}

/// Reads an id that is empty if there is none.
fn optional_id(key: &str, bytes: &[u8]) -> Result<Option<Uuid>, Error> {
    if bytes.is_empty() { Ok(None) } else { id(key, bytes).map(Some) }
}

pub(crate) fn from_chunks(chunks: &[Chunk]) -> Vec<StoredChunk> {
    let offset = |offset: &Offset| StoredOffset {
        shelf: offset.shelf.get(),
        volume: offset.volume.get(),
        position: offset.position,
    };
    let chunk = |chunk: &Chunk| StoredChunk {
        length: chunk.length,
        crc32c: chunk.crc32c,
        offsets: chunk.offsets.iter().map(offset).collect(),
    };
    chunks.iter().map(chunk).collect()
}

pub(crate) fn to_chunks(chunks: Vec<StoredChunk>) -> Vec<Chunk> {
    let offset = |offset: StoredOffset| Offset {
        shelf: ShelfId::new(offset.shelf),
        volume: VolumeId::new(offset.volume),
        position: offset.position,
    };
    let chunk = |chunk: StoredChunk| Chunk {
        length: chunk.length,
        crc32c: chunk.crc32c,
        offsets: chunk.offsets.into_iter().map(offset).collect(),
    };
    chunks.into_iter().map(chunk).collect()
}

/// The format of an upload with tags. Older versions would make an object without them.
pub(crate) const TAGS_FORMAT: u32 = 2;

// Each returns the record that takes the place of `old`. That is empty if the record is a new
// one, whatever it replaces.

pub(crate) fn encode_bucket(bucket: &Bucket, old: &[u8]) -> Vec<u8> {
    let Bucket { record, deleting, cors_change, expiry_change } = bucket;
    let rule = |rule: &CorsRule| {
        let CorsRule { id, origins, methods, headers, exposed, max_age } = rule.clone();
        StoredCorsRule { id, origins, methods, headers, exposed, max_age }
    };
    let expiry_rule = |rule: &ExpiryRule| {
        let rule = rule.clone();
        StoredExpiryRule {
            id: rule.id,
            is_enabled: rule.is_enabled,
            prefix: rule.prefix,
            tags: rule.tags,
            larger_than: rule.larger_than,
            smaller_than: rule.smaller_than,
            object_days: rule.object_days,
            upload_days: rule.upload_days,
            has_filter: rule.has_filter,
        }
    };
    let stored = StoredBucket {
        id: record.id.into(),
        created_ms: record.created_ms,
        replicas: record.replicas,
        deleting: *deleting,
        cors: record.cors.iter().map(rule).collect(),
        cors_change: cors_change.map(Vec::from).unwrap_or_default(),
        expiry: record.expiry.iter().map(expiry_rule).collect(),
        expiry_change: expiry_change.map(Vec::from).unwrap_or_default(),
    };
    keep_unknown::<StoredBucket>(stored.encode_to_vec(), old)
}

pub(crate) fn decode_bucket(key: &str, value: &[u8]) -> Result<Bucket, Error> {
    let bucket: StoredBucket = read_record(key, value)?;
    let rule = |rule: StoredCorsRule| {
        let StoredCorsRule { id, origins, methods, headers, exposed, max_age } = rule;
        CorsRule { id, origins, methods, headers, exposed, max_age }
    };
    let expiry_rule = |rule: StoredExpiryRule| ExpiryRule {
        id: rule.id,
        is_enabled: rule.is_enabled,
        prefix: rule.prefix,
        tags: rule.tags,
        larger_than: rule.larger_than,
        smaller_than: rule.smaller_than,
        object_days: rule.object_days,
        upload_days: rule.upload_days,
        has_filter: rule.has_filter,
    };
    let record = BucketRecord {
        id: id(key, &bucket.id)?,
        created_ms: bucket.created_ms,
        replicas: bucket.replicas,
        cors: bucket.cors.into_iter().map(rule).collect(),
        expiry: bucket.expiry.into_iter().map(expiry_rule).collect(),
    };
    let cors_change = optional_id(key, &bucket.cors_change)?;
    let expiry_change = optional_id(key, &bucket.expiry_change)?;
    Ok(Bucket { record, deleting: bucket.deleting, cors_change, expiry_change })
}

pub(crate) fn encode_object(object: &ObjectRecord, old: &[u8]) -> Vec<u8> {
    let (chunks, upload, parts) = match &object.contents {
        Contents::Chunks(chunks) => (from_chunks(chunks), Vec::new(), Vec::new()),
        Contents::Parts { upload, parts } => {
            let part = |part: &PartRef| StoredPartRef {
                number: part.number,
                size: part.size,
                etag: part.etag.clone(),
                checksum: part.checksum.clone(),
            };
            (Vec::new(), (*upload).into(), parts.iter().map(part).collect())
        }
    };
    let stored = StoredObject {
        id: object.id.into(),
        created_ms: object.created_ms,
        size: object.size,
        etag: object.etag.clone(),
        headers: object.headers.clone(),
        metadata: object.metadata.clone(),
        chunks,
        upload,
        parts,
        checksum: object.checksum.clone(),
        tags: object.tags.clone(),
        tagged: object.tagged.map(Vec::from).unwrap_or_default(),
        replaced: object.replaced.iter().flat_map(|id| *id.as_bytes()).collect(),
    };
    keep_unknown::<StoredObject>(stored.encode_to_vec(), old)
}

pub(crate) fn decode_object(key: &str, value: &[u8]) -> Result<ObjectRecord, Error> {
    let object: StoredObject = read_record(key, value)?;
    let part = |part: StoredPartRef| PartRef {
        number: part.number,
        size: part.size,
        etag: part.etag,
        checksum: part.checksum,
    };
    let contents = match optional_id(key, &object.upload)? {
        Some(upload) => Contents::Parts { upload, parts: object.parts.into_iter().map(part).collect() },
        None => Contents::Chunks(to_chunks(object.chunks)),
    };
    Ok(ObjectRecord {
        id: id(key, &object.id)?,
        created_ms: object.created_ms,
        size: object.size,
        etag: object.etag,
        checksum: object.checksum,
        headers: object.headers,
        metadata: object.metadata,
        tags: object.tags,
        tagged: optional_id(key, &object.tagged)?,
        contents,
        replaced: object.replaced.chunks(16).map(|bytes| id(key, bytes)).collect::<Result<_, _>>()?,
    })
}

pub(crate) fn encode_upload(upload: &StartedUpload, old: &[u8]) -> Vec<u8> {
    let UploadRecord { created_ms, upload: NewUpload { headers, metadata, tags } } = upload.record.clone();
    let over = upload.completing.and_then(|completing| completing.over).map(Vec::from).unwrap_or_default();
    let completing_ms = upload.completing.map_or(0, |completing| completing.since_ms);
    let aborted_ms = upload.aborted_ms.unwrap_or_default();
    let has_tags = !tags.is_empty();
    let going = upload.going.map(Vec::from).unwrap_or_default();
    let stored = StoredUpload { created_ms, headers, metadata, over, completing_ms, aborted_ms, tags, going };
    let value = keep_unknown::<StoredUpload>(stored.encode_to_vec(), old);
    if has_tags { with_format(value, TAGS_FORMAT) } else { value }
}

pub(crate) fn decode_upload(key: &str, value: &[u8]) -> Result<StartedUpload, Error> {
    let upload: StoredUpload = read_record(key, value)?;
    let since_ms = upload.completing_ms;
    let over = optional_id(key, &upload.over)?;
    let going = optional_id(key, &upload.going)?;
    let completing = (since_ms != 0).then_some(Completing { over, since_ms });
    let new = NewUpload { headers: upload.headers, metadata: upload.metadata, tags: upload.tags };
    let record = UploadRecord { created_ms: upload.created_ms, upload: new };
    let aborted_ms = (upload.aborted_ms != 0).then_some(upload.aborted_ms);
    Ok(StartedUpload { record, completing, aborted_ms, going })
}

pub(crate) fn encode_part(part: &Part, old: &[u8]) -> Vec<u8> {
    let version = |PartVersion { record, sealed }: &PartVersion| StoredPartVersion {
        created_ms: record.created_ms,
        size: record.part.size,
        etag: record.part.etag.clone(),
        chunks: from_chunks(&record.part.chunks),
        sealed: *sealed,
        checksum: record.part.checksum.clone(),
    };
    let versions = part.versions.iter().map(version).collect();
    let stored = StoredPart { object: part.object.clone(), versions };
    keep_unknown::<StoredPart>(stored.encode_to_vec(), old)
}

pub(crate) fn decode_part(key: &str, value: &[u8]) -> Result<Part, Error> {
    let StoredPart { object, versions } = read_record(key, value)?;
    // Whoever cleans up looks there before it deletes the part
    if !object.starts_with(key::OBJECTS) {
        return Err(invalid(key, "it is a part of no object"));
    }
    let version = |version: StoredPartVersion| PartVersion {
        record: PartRecord {
            created_ms: version.created_ms,
            part: NewPart {
                size: version.size,
                etag: version.etag,
                checksum: version.checksum,
                chunks: to_chunks(version.chunks),
                started: None,
            },
        },
        sealed: version.sealed,
    };
    Ok(Part { object, versions: versions.into_iter().map(version).collect() })
}

#[cfg(test)]
#[path = "tests/encoding.rs"]
mod tests;
