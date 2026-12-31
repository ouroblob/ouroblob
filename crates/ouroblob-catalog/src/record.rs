use std::collections::BTreeMap;

use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::ChunkOwner;
use crate::ExpiryRule;

/// Names and their values, such as `content-type` and `text/plain`.
pub type Headers = BTreeMap<String, String>;

/// A bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketRecord {
    /// Tells it from another bucket that had the same name before.
    pub id: Uuid,
    /// When it was created, in milliseconds since 1970.
    pub created_ms: u64,
    /// How many copies its chunks have.
    pub replicas: u32,
    /// Which pages of other origins may use it. The first rule that fits counts.
    pub cors: Vec<CorsRule>,
    /// Which objects and uploads are deleted once they are old. Each rule counts.
    pub expiry: Vec<ExpiryRule>,
}

/// Says that browsers may send some requests from pages of other origins. In an origin or a
/// header, one `*` stands for anything.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CorsRule {
    /// How the user calls it.
    pub id: Option<String>,
    /// The origins of the pages.
    pub origins: Vec<String>,
    /// The methods of the requests.
    pub methods: Vec<String>,
    /// The headers that the requests may have.
    pub headers: Vec<String>,
    /// The headers of the answers that the pages may read.
    pub exposed: Vec<String>,
    /// For how many seconds a browser may remember this.
    pub max_age: Option<u32>,
}

/// New settings of a bucket, which replace the old ones of that kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BucketChange {
    /// Goes to [`BucketRecord::cors`].
    Cors(Vec<CorsRule>),
    /// Goes to [`BucketRecord::expiry`].
    Expiry(Vec<ExpiryRule>),
}

/// A piece of the data of an object or a part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chunk {
    /// The number of bytes in it.
    pub length: u64,
    /// The CRC32C of its data. It tells whether what is at one of the offsets is this
    /// chunk, and not that of somebody else on a disk that was copied or put back.
    pub crc32c: u32,
    /// Where its copies are. All of them are the same.
    pub offsets: Vec<Offset>,
}

/// What a client knows about an object when it commits it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NewObject {
    /// The number of bytes in it.
    pub size: u64,
    /// The entity tag, without quotes.
    pub etag: String,
    /// A checksum of the data that the writer gave, in a form that only writers and
    /// readers know.
    pub checksum: Option<String>,
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What the user has sorted it by. It can change without the object.
    pub tags: Headers,
    /// Its data, in order. An empty object has none.
    pub chunks: Vec<Chunk>,
    /// The owner that its chunks were written with. If it is given and the object has
    /// another key by now, then the bucket is not there any more that it was for.
    pub owner: Option<ChunkOwner>,
    /// When its first chunk was written, if the catalog should look at that. It takes no object
    /// whose chunks may be deleted already: see [`ouroblob_types::MAX_WRITE_TIME`].
    pub started: Option<Stopwatch>,
}

/// An object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRecord {
    /// Tells it from other objects that had or will have the same name.
    pub id: Uuid,
    /// When it was committed, in milliseconds since 1970.
    pub created_ms: u64,
    /// The number of bytes in it.
    pub size: u64,
    /// The entity tag, without quotes.
    pub etag: String,
    /// A checksum of the data that the writer gave, in a form that only writers and
    /// readers know.
    pub checksum: Option<String>,
    /// The content type and other headers that are returned with it.
    pub headers: Headers,
    /// What the user says about it.
    pub metadata: Headers,
    /// What the user has sorted it by. It can change without the object.
    pub tags: Headers,
    /// Tells the last change of the tags from others, if they were changed since the object
    /// was written.
    pub tagged: Option<Uuid>,
    /// Where its data is.
    pub contents: Contents,
    /// The ids of the objects that were there before it, the last one first, each followed by
    /// that of its upload if it has one. Older ones are left out if there are too many, and
    /// it starts again once the object is deleted. So whoever is overtaken can tell what has
    /// become of its own write.
    pub replaced: Vec<Uuid>,
}

/// Where the data of an object is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Contents {
    /// In these chunks, in order.
    Chunks(Vec<Chunk>),
    /// In the parts of an upload, whose records list the chunks.
    Parts {
        /// The upload.
        upload: Uuid,
        /// The parts in order.
        parts: Vec<PartRef>,
    },
}

/// A part that an object refers to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartRef {
    /// Its number in the upload.
    pub number: u32,
    /// The number of bytes in it.
    pub size: u64,
    /// The entity tag, without quotes.
    pub etag: String,
    /// The checksum of the part, in the form that its writer gave.
    pub checksum: Option<String>,
}

/// What a client knows about an object when it starts an upload.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NewUpload {
    /// The headers that the object will get.
    pub headers: Headers,
    /// The metadata that the object will get.
    pub metadata: Headers,
    /// The tags that the object will get.
    pub tags: Headers,
}

/// An upload that was started, and neither completed nor aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadRecord {
    /// When it was started, in milliseconds since 1970.
    pub created_ms: u64,
    /// What the object will get.
    pub upload: NewUpload,
}

/// An upload in a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    /// The name that the object will have.
    pub name: String,
    /// Tells it from other uploads, also of the same name.
    pub id: Uuid,
    /// The upload itself.
    pub record: UploadRecord,
}

/// What a client knows about a part when it commits it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NewPart {
    /// The number of bytes in it.
    pub size: u64,
    /// The entity tag, without quotes.
    pub etag: String,
    /// A checksum of the data that the writer gave, in a form that only writers and
    /// readers know.
    pub checksum: Option<String>,
    /// Its data, in order.
    pub chunks: Vec<Chunk>,
    /// Like [`NewObject::started`]. The catalog doesn't keep it.
    pub started: Option<Stopwatch>,
}

/// A part of an upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartRecord {
    /// When it was committed, in milliseconds since 1970.
    pub created_ms: u64,
    /// The part itself.
    pub part: NewPart,
}
