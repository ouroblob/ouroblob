//! The archives in the store of the cluster state: shelves whose volumes are objects in a
//! bucket of an S3 server. No node has them. Each has an id like any other shelf, so a place
//! in it looks like one on a disk.

use std::time::Duration;

use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::Records;
use ouroblob_meta::keep_unknown;
use ouroblob_meta::now_ms;
use ouroblob_meta::read_record;
use ouroblob_types::Disk;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use prost::Message;

use crate::ChunkOwner;
use crate::Error;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::invalid;

/// The keys of all archives start with it, and no others.
const ARCHIVES: &str = "archive:";
/// The keys of the volumes of all archives start with it, and no others.
const VOLUMES: &str = "archived:";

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
    /// The marks that this cluster has written into the bucket or was about to, the last one at
    /// the end. Any other one there is from another cluster. A server can also do an older write
    /// late, so the last ones are kept.
    pub marks: Vec<Uuid>,
    /// Whether one of them was surely there once.
    pub is_marked: bool,
    /// Whether another cluster has taken it over, such as one that has a copy of the same
    /// catalog. It is only read then.
    pub is_left: bool,
    /// Whether another cluster still reads what is in it. Nothing in it is deleted then.
    pub is_shared: bool,
    /// From when on the process that has it now deletes something, in milliseconds since 1970.
    /// Only to be shown: a copy of the catalog has it as well, so nobody may go by it.
    pub frees_from_ms: u64,
}

/// How many marks of an archive are kept.
pub const MAX_MARKS: usize = 100;

/// A volume of an archive, or one that somebody has begun to write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchivedVolume {
    /// Its id. Never used again for another one.
    pub id: VolumeId,
    /// When somebody began to write it, in milliseconds since 1970.
    pub created_ms: u64,
    /// How many bytes it has. Nothing if nobody has finished it.
    pub length: Option<u64>,
    /// Since when it is known that nothing in it is used, if it stays for a while after that.
    pub unused_ms: Option<u64>,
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
    #[prost(bytes = "vec", repeated, tag = "6")]
    marks: Vec<Vec<u8>>,
    #[prost(bool, tag = "7")]
    is_marked: bool,
    #[prost(bool, tag = "8")]
    is_left: bool,
    #[prost(bool, tag = "9")]
    is_shared: bool,
    #[prost(uint64, tag = "10")]
    frees_from_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
struct StoredArchivedVolume {
    #[prost(uint64, tag = "1")]
    created_ms: u64,
    #[prost(uint64, optional, tag = "2")]
    length: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    unused_ms: Option<u64>,
}

/// The archives of the cluster.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Archives {
    /// Returns the archive at a place that this cluster hasn't left. A new one is registered
    /// first.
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

    /// Changes the marks of an archive, and what is known about other clusters, if nobody else has
    /// changed them since `last` was read. Returns whether it has.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archive_change(&self, last: &ArchiveRecord, new: &ArchiveRecord) -> Result<bool, Error>;

    /// Notes that somebody begins to write a volume. Returns nothing if there is one with that
    /// id.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be noted all the same.
    async fn archived_create(
        &self,
        shelf: ShelfId,
        volume: VolumeId,
    ) -> Result<Option<ArchivedVolume>, Error>;

    /// Notes something else about a volume. If it is gone, that is fine.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archived_change(&self, shelf: ShelfId, volume: ArchivedVolume) -> Result<(), Error>;

    /// Returns all volumes of an archive.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archived_list(&self, shelf: ShelfId) -> Result<Vec<ArchivedVolume>, Error>;

    /// Forgets a volume. If it is gone already, that is fine.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn archived_delete(&self, shelf: ShelfId, volume: VolumeId) -> Result<(), Error>;

    /// Puts the place of a chunk in an archive into the record that lists it, instead of the
    /// `old` ones. Returns whether it lists that place now: not if the chunk was deleted or its
    /// places have changed.
    ///
    /// Only once the cluster has [`ARCHIVE_FORMAT`], as no older version can read the record.
    ///
    /// # Errors
    ///
    /// When the store fails. It may be there all the same.
    /// [`Error::TooSlow`] without a change once `started`, from before the volume was noted, is
    /// `limit` ago: it may be deleted by then.
    async fn chunk_archive(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        place: Offset,
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error>;
}

/// The format of records that have a place in an archive.
pub const ARCHIVE_FORMAT: u32 = 2;

fn key(shelf: ShelfId) -> String {
    format!("{ARCHIVES}{:020}", shelf.get())
}

fn volume_key(shelf: ShelfId, volume: VolumeId) -> String {
    format!("{VOLUMES}{:020}:{:020}", shelf.get(), volume.get())
}

fn encode(archive: &ArchiveRecord, old: &[u8]) -> Vec<u8> {
    let ArchivePlace { endpoint, bucket, prefix } = archive.place.clone();
    let stored = StoredArchive {
        uuid: archive.uuid.into(),
        created_ms: archive.created_ms,
        endpoint,
        bucket,
        prefix,
        marks: archive.marks.iter().map(|mark| (*mark).into()).collect(),
        is_marked: archive.is_marked,
        is_left: archive.is_left,
        is_shared: archive.is_shared,
        frees_from_ms: archive.frees_from_ms,
    };
    keep_unknown::<StoredArchive>(stored.encode_to_vec(), old)
}

fn decode(key: &str, value: &[u8]) -> Result<ArchiveRecord, Error> {
    let shelf = key.strip_prefix(ARCHIVES).and_then(|shelf| shelf.parse().ok());
    let shelf = shelf.ok_or_else(|| invalid(key, "it has no id of a shelf"))?;
    let stored: StoredArchive = read_record(key, value)?;
    let id =
        |bytes: &[u8]| Uuid::from_slice(bytes).map_err(|_| invalid(key, "it has an id without 16 bytes"));
    let StoredArchive { endpoint, bucket, prefix, .. } = stored;
    Ok(ArchiveRecord {
        shelf: ShelfId::new(shelf),
        uuid: id(&stored.uuid)?,
        created_ms: stored.created_ms,
        place: ArchivePlace { endpoint, bucket, prefix },
        marks: stored.marks.iter().map(|mark| id(mark)).collect::<Result<_, _>>()?,
        is_marked: stored.is_marked,
        is_left: stored.is_left,
        is_shared: stored.is_shared,
        frees_from_ms: stored.frees_from_ms,
    })
}

/// What an archive says instead of a file system in the list of shelves, unlike any disk.
pub const ARCHIVE_FILESYSTEM: &str = "s3";

impl<S: Meta + Records> Archives for RecordCatalog<S> {
    async fn archive_register(&self, place: &ArchivePlace) -> Result<ArchiveRecord, Error> {
        let mut archives = self.archive_list().await?.into_iter();
        if let Some(known) = archives.find(|archive| archive.place == *place && !archive.is_left) {
            return Ok(known);
        }
        let uuid = Uuid::new_v4();
        // If this stops here, the id is never used
        let shelf = NewShelf {
            uuid,
            disk: Disk::Hdd,
            zone: String::new(),
            capacity_bytes: 0,
            filesystem: ARCHIVE_FILESYSTEM.to_owned(),
            device: place.bucket.clone(),
            serial: String::new(),
        };
        let shelf = self.store.shelf_register(shelf).await?.id;
        let archive = ArchiveRecord {
            shelf,
            uuid,
            created_ms: now_ms(),
            place: place.clone(),
            marks: Vec::new(),
            is_marked: false,
            is_left: false,
            is_shared: false,
            frees_from_ms: 0,
        };
        // Nobody else has this id, so if a record is there, it is this one
        self.store.record_put(&key(shelf), encode(&archive, &[]), None).await?;
        Ok(archive)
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

    async fn archive_change(&self, last: &ArchiveRecord, new: &ArchiveRecord) -> Result<bool, Error> {
        let key = key(last.shelf);
        let Some(stored) = self.store.record_get(&key).await? else { return Ok(false) };
        let now = decode(&key, &stored.value)?;
        if now != *last {
            // It may have been done before, without an answer
            return Ok(now == *new);
        }
        let value = encode(new, &stored.value);
        if self.store.record_put(&key, value, Some(stored.version)).await?.is_some() {
            return Ok(true);
        }
        Ok(self.archive_find(last.shelf, Read::Fresh).await?.as_ref() == Some(new))
    }

    async fn archived_create(
        &self,
        shelf: ShelfId,
        volume: VolumeId,
    ) -> Result<Option<ArchivedVolume>, Error> {
        let new = ArchivedVolume { id: volume, created_ms: now_ms(), length: None, unused_ms: None };
        let stored = StoredArchivedVolume { created_ms: new.created_ms, ..StoredArchivedVolume::default() };
        let created = self.store.record_put(&volume_key(shelf, volume), stored.encode_to_vec(), None).await?;
        Ok(created.map(|_| new))
    }

    async fn archived_change(&self, shelf: ShelfId, volume: ArchivedVolume) -> Result<(), Error> {
        let ArchivedVolume { id, created_ms, length, unused_ms } = volume;
        let key = volume_key(shelf, id);
        while let Some(old) = self.store.record_get(&key).await? {
            let stored = StoredArchivedVolume { created_ms, length, unused_ms }.encode_to_vec();
            let value = keep_unknown::<StoredArchivedVolume>(stored, &old.value);
            if value == old.value || self.store.record_put(&key, value, Some(old.version)).await?.is_some() {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn archived_list(&self, shelf: ShelfId) -> Result<Vec<ArchivedVolume>, Error> {
        let prefix = format!("{VOLUMES}{:020}:", shelf.get());
        let (mut pages, mut volumes) = (self.pages(&prefix), Vec::new());
        while let Some(page) = pages.next().await? {
            for record in page {
                let id = record.key.strip_prefix(&prefix).and_then(|id| id.parse().ok());
                let id = id.ok_or_else(|| invalid(&record.key, "it has no id of a volume"))?;
                let StoredArchivedVolume { created_ms, length, unused_ms } =
                    read_record(&record.key, &record.value)?;
                volumes.push(ArchivedVolume { id: VolumeId::new(id), created_ms, length, unused_ms });
            }
        }
        Ok(volumes)
    }

    async fn archived_delete(&self, shelf: ShelfId, volume: VolumeId) -> Result<(), Error> {
        self.record_remove(&volume_key(shelf, volume)).await
    }

    async fn chunk_archive(
        &self,
        owner: &ChunkOwner,
        old: &[Offset],
        place: Offset,
        started: Stopwatch,
        limit: Duration,
    ) -> Result<bool, Error> {
        self.chunk_move(owner, old, &[place], Some(ARCHIVE_FORMAT), (started, limit)).await
    }
}

#[cfg(test)]
#[path = "tests/archive.rs"]
pub(crate) mod tests;
