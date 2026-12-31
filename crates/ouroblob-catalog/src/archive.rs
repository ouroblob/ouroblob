//! The archives in the store of the cluster state: shelves whose volumes are objects in a
//! bucket of an S3 server. No node has them. Each has an id like any other shelf, so a place
//! in it looks like one on a disk.

use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::Records;
use ouroblob_meta::now_ms;
use ouroblob_meta::read_record;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use prost::Message;

use crate::Error;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::invalid;

/// The keys of all archives start with it, and no others.
const ARCHIVES: &str = "archive:";

/// An archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveRecord {
    /// The shelf that it is in the places of chunks.
    pub shelf: ShelfId,
    /// Tells it from all others, also of other clusters that use the same bucket.
    pub uuid: Uuid,
    /// When it was registered, in milliseconds since 1970.
    pub created_ms: u64,
    /// Where it is.
    pub place: ArchivePlace,
}

/// Where the volumes of an archive are. The keys for it are never in the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivePlace {
    /// The address of the server, such as `https://s3.example.com`, as a `Bucket` writes it.
    pub endpoint: String,
    /// The bucket.
    pub bucket: String,
    /// What the names of all its objects there start with, or empty.
    pub prefix: String,
}

#[derive(Clone, PartialEq, Message)]
struct StoredArchive {
    #[prost(bytes = "vec", tag = "1")]
    uuid: Vec<u8>,
    #[prost(uint64, tag = "2")]
    created_ms: u64,
    #[prost(string, tag = "3")]
    endpoint: String,
    #[prost(string, tag = "4")]
    bucket: String,
    #[prost(string, tag = "5")]
    prefix: String,
}

/// The archives of the cluster.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Archives {
    /// Returns the archive at a place. A new one is registered first.
    ///
    /// Only once every program of the cluster knows archives: an older one takes this shelf for
    /// a disk that is lost.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archive_register(&self, place: &ArchivePlace) -> Result<ArchiveRecord, Error>;

    /// Returns the archive that is this shelf, if it is one.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archive_find(&self, shelf: ShelfId, read: Read) -> Result<Option<ArchiveRecord>, Error>;

    /// Returns all archives.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archive_list(&self) -> Result<Vec<ArchiveRecord>, Error>;
}

fn key(shelf: ShelfId) -> String {
    format!("{ARCHIVES}{:020}", shelf.get())
}

fn decode(key: &str, value: &[u8]) -> Result<ArchiveRecord, Error> {
    let shelf = key.strip_prefix(ARCHIVES).and_then(|shelf| shelf.parse().ok());
    let shelf = shelf.ok_or_else(|| invalid(key, "it has no id of a shelf"))?;
    let stored: StoredArchive = read_record(key, value)?;
    let uuid = Uuid::from_slice(&stored.uuid).map_err(|_| invalid(key, "it has an id without 16 bytes"))?;
    let StoredArchive { created_ms, endpoint, bucket, prefix, .. } = stored;
    let place = ArchivePlace { endpoint, bucket, prefix };
    Ok(ArchiveRecord { shelf: ShelfId::new(shelf), uuid, created_ms, place })
}

impl<S: Meta + Records> Archives for RecordCatalog<S> {
    async fn archive_register(&self, place: &ArchivePlace) -> Result<ArchiveRecord, Error> {
        let known = self.archive_list().await?.into_iter().find(|archive| archive.place == *place);
        if let Some(known) = known {
            return Ok(known);
        }
        let uuid = Uuid::new_v4();
        // If this stops here, the id is never used
        let shelf = NewShelf {
            uuid,
            disk: Disk::Hdd,
            zone: String::new(),
            capacity_bytes: 0,
            filesystem: "s3".to_owned(),
            device: place.bucket.clone(),
            serial: String::new(),
        };
        let shelf = self.store.shelf_register(shelf).await?.id;
        let ArchivePlace { endpoint, bucket, prefix } = place.clone();
        let created_ms = now_ms();
        let stored = StoredArchive { uuid: uuid.into(), created_ms, endpoint, bucket, prefix };
        // Nobody else has this id, so if a record is there, it is this one
        self.store.record_put(&key(shelf), stored.encode_to_vec(), None).await?;
        Ok(ArchiveRecord { shelf, uuid, created_ms, place: place.clone() })
    }

    async fn archive_find(&self, shelf: ShelfId, read: Read) -> Result<Option<ArchiveRecord>, Error> {
        let key = key(shelf);
        self.read(&key, read).await?.map(|value| decode(&key, &value)).transpose()
    }

    async fn archive_list(&self) -> Result<Vec<ArchiveRecord>, Error> {
        let (mut pages, mut archives) = (self.pages(ARCHIVES), Vec::new());
        while let Some(page) = pages.next().await? {
            for record in page {
                archives.push(decode(&record.key, &record.value)?);
            }
        }
        Ok(archives)
    }
}

#[cfg(test)]
#[path = "tests/archive.rs"]
pub(crate) mod tests;
