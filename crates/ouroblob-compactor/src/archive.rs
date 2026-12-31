//! How old data moves into an archive, and how its space there is freed.
//!
//! An archive is a bucket of an S3 server, which has whole volumes. What is there counts as safe:
//! nobody makes copies of it. So a record gets a place there only once the whole chunk was read
//! back from it, and the copies on the nodes go away like all that is not used any more.

use std::cell::Cell;
use std::cell::RefCell;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use ouroblob_archive::Archive;
use ouroblob_archive::Bucket;
use ouroblob_archive::BucketOptions;
use ouroblob_archive::Error as ArchiveError;
use ouroblob_catalog::ARCHIVE_FORMAT;
use ouroblob_catalog::ArchivePlace;
use ouroblob_catalog::ArchiveRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::MAX_MARKS;
use ouroblob_catalog::Read;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;

/// Where old data goes, and when.
#[derive(Clone, Debug)]
pub struct ArchiveOptions {
    /// The bucket.
    pub bucket: BucketOptions,
    /// What the names of all objects of the archive start with.
    pub prefix: String,
    /// How old an object must be to go there. Without it, none does, and only the space there
    /// is freed.
    pub after: Option<Duration>,
    /// About how large the volumes are. With less than that, nothing is moved.
    pub volume: u64,
    /// How long a volume stays after nothing in it is used any more. If the catalog is ever put
    /// back to an older state, that state can use it again.
    pub keep: Duration,
    /// How often to look whether another cluster has taken the archive over. All clusters must
    /// have the same.
    pub watch: Duration,
    /// For how long each process that takes the archive over deletes nothing there, so that
    /// another cluster that needs something notices it: at least [`WATCHES`] times `watch`. A
    /// cluster with a copy of the catalog can't know that it is one, so this begins with each
    /// start.
    pub wait: Duration,
}

/// How often another cluster must have looked before anything is deleted.
pub const WATCHES: u32 = 6;

/// What this process knows about the archive that it writes to.
#[derive(Debug)]
pub(crate) struct ArchiveWork {
    options: ArchiveOptions,
    bucket: Bucket,
    place: ArchivePlace,
    /// What this process writes into the bucket each time that it takes the archive over. With
    /// one for each time, a write that the server does late would look like that of another.
    mark: Uuid,
    owned: RefCell<Option<Owned>>,
    /// Whether it was said that the cluster can't have an archive yet.
    is_too_old: Cell<bool>,
}

/// An archive that this process has taken over.
#[derive(Clone, Debug)]
struct Owned {
    record: ArchiveRecord,
    archive: Archive,
    since: Instant,
}

impl<C, M, N> Compactor<C, M, N> {
    /// Lets old data go into an archive.
    ///
    /// # Errors
    ///
    /// When the options make no sense. Nobody has asked the server yet.
    pub async fn with_archive(mut self, options: ArchiveOptions) -> Result<Self, Error> {
        if options.wait < options.watch * WATCHES {
            return Err(Error::TooYoung { least: options.watch * WATCHES });
        }
        let bucket = Bucket::new(options.bucket.clone()).await?;
        let place = ArchivePlace {
            endpoint: bucket.endpoint().to_owned(),
            bucket: options.bucket.bucket.clone(),
            prefix: options.prefix.clone(),
        };
        let (owned, is_too_old) = Default::default();
        let mark = Uuid::new_v4();
        let work = ArchiveWork { options, bucket, place, mark, owned, is_too_old };
        self.archive = Some(work);
        Ok(self)
    }

    /// How long nothing in the archive is deleted yet, if this process has one.
    pub(crate) fn archive_waits(&self) -> Option<Duration> {
        let work = self.archive.as_ref()?;
        let owned = work.owned.borrow();
        Some(work.options.wait.saturating_sub(owned.as_ref()?.since.elapsed()))
    }

    /// Whether a chunk is in an archive.
    pub(crate) fn is_archived(&self, chunk: &Chunk) -> bool {
        chunk.offsets.iter().any(|offset| self.shelves.is_archive(offset.shelf))
    }
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Takes the archive over. Returns whether there is more to do at once.
    ///
    /// It can stop at any point, and runs next to all other work, which never waits for it.
    ///
    /// # Errors
    ///
    /// When the archive, the catalog or the nodes fail. A later one goes on.
    pub async fn archive_round(&self) -> Result<bool, Error> {
        let Some(work) = &self.archive else { return Ok(false) };
        // Older programs take the archive for a disk that is lost
        let format = self.cluster.config_get(CLUSTER_FORMAT).await.map_err(Error::Cluster)?;
        if format < ARCHIVE_FORMAT {
            if !work.is_too_old.replace(true) {
                tracing::warn!("nothing goes into the archive before `ouroblob finish-upgrade` was run");
            }
            return Ok(false);
        }
        let mut owned = self.archive_take(work).await?;
        self.archive_is_shared(work, &mut owned).await?;
        for record in self.again.call(async || self.catalog.archive_list().await).await? {
            self.shelves.add_archive(record.shelf);
        }
        Ok(false)
    }

    /// Returns the archive if it is still that of this process, or takes it over. Another
    /// cluster can use it if it has a copy of the catalog. Then this one only reads it, and
    /// begins another one.
    async fn archive_take(&self, work: &ArchiveWork) -> Result<Owned, Error> {
        let owned = work.owned.borrow().clone();
        if let Some(owned) = owned {
            match self.archive_check(work, &owned).await {
                Err(Error::NotMine) => {}
                result => return result.map(|()| owned),
            }
        }
        loop {
            let record = self.again.call(async || self.catalog.archive_register(&work.place).await).await?;
            let archive = Archive::new(work.bucket.clone(), &work.place.prefix, record.uuid);
            let is_mine = match archive.mark_read().await? {
                Some(found) => record.marks.contains(&found),
                // Nobody has ever written one. Otherwise, it isn't there now, and nobody can tell
                None if !record.is_marked => true,
                None => return Err(ArchiveError::NotFound("mark of its owner".to_owned()).into()),
            };
            if !is_mine {
                self.archive_leave(&archive, &record).await?;
                continue;
            }
            // In the record first, so that this cluster knows it again, whenever this stops
            let mut next = record.clone();
            next.marks.retain(|mark| *mark != work.mark);
            next.marks.push(work.mark);
            next.marks.drain(..next.marks.len().saturating_sub(MAX_MARKS));
            self.archive_note(&record, &next).await?;
            archive.mark_write(work.mark).await?;
            let wait = u64::try_from(work.options.wait.as_millis()).unwrap_or(u64::MAX);
            let frees_from_ms = now_ms().saturating_add(wait);
            let record = ArchiveRecord { is_marked: true, frees_from_ms, ..next.clone() };
            self.archive_note(&next, &record).await?;
            let owned = Owned { record, archive, since: Instant::now() };
            work.owned.replace(Some(owned.clone()));
            return Ok(owned);
        }
    }

    /// Changes the record of an archive, which nobody else does while this is the compactor.
    async fn archive_note(&self, last: &ArchiveRecord, new: &ArchiveRecord) -> Result<(), Error> {
        let change = async || self.catalog.archive_change(last, new).await;
        if self.again.call(change).await? { Ok(()) } else { Err(Error::NotMine) }
    }

    /// Notes that another cluster has taken an archive over, and tells that one not to delete
    /// what this one needs.
    async fn archive_leave(&self, archive: &Archive, record: &ArchiveRecord) -> Result<(), Error> {
        self.note_problem();
        tracing::error!(
            shelf = %record.shelf,
            "another cluster uses the same archive, such as one with a copy of the catalog. This one only \
             reads it from now on, and begins another one. The other one deletes nothing there any more: \
             see skills/archive"
        );
        archive.share().await?;
        self.archive_note(record, &ArchiveRecord { is_left: true, ..record.clone() }).await
    }

    /// How long to wait before the next round. If the archive can't be taken over, another
    /// cluster may have it, which must hear soon that this one still needs what is there.
    pub(crate) fn archive_pause(&self) -> Duration {
        let watch = self.archive.as_ref().filter(|work| work.owned.borrow().is_none());
        let every = self.options.repair_interval;
        watch.map_or(every, |work| every.min(work.options.watch))
    }

    /// Whether another cluster needs what is in the archive. Notes it for `ouroblob status`.
    async fn archive_is_shared(&self, work: &ArchiveWork, owned: &mut Owned) -> Result<bool, Error> {
        let is_shared = owned.archive.is_shared().await?;
        if is_shared != owned.record.is_shared {
            let record = ArchiveRecord { is_shared, ..owned.record.clone() };
            self.archive_note(&owned.record, &record).await?;
            owned.record = record.clone();
            // Only that, as the time may be another one by now
            if let Some(now) = work.owned.borrow_mut().as_mut() {
                now.record = record;
            }
            if is_shared {
                tracing::error!(
                    shelf = %owned.record.shelf,
                    "another cluster needs what is in the archive, so nothing there is deleted: see skills/archive"
                );
            }
        }
        Ok(is_shared)
    }

    /// Looks again and again whether another cluster has taken the archive over, also while a
    /// round takes long.
    pub(crate) async fn archive_watch(&self) {
        let Some(work) = &self.archive else { return };
        loop {
            sleep(work.options.watch).await;
            let owned = work.owned.borrow().clone();
            if let Some(owned) = owned
                && let Err(error) = self.archive_check(work, &owned).await
            {
                tracing::debug!(%error, "can't tell who has the archive");
            }
        }
    }

    /// Fails if somebody else has taken over the archive.
    async fn archive_check(&self, work: &ArchiveWork, owned: &Owned) -> Result<(), Error> {
        let found = owned.archive.mark_read().await?;
        if found == Some(work.mark) {
            return Ok(());
        }
        let find = async || self.catalog.archive_find(owned.record.shelf, Read::Fresh).await;
        let now = self.again.call(find).await?;
        match found {
            // This cluster, in another process
            _ if now.is_none_or(|now| now.marks != owned.record.marks || now.is_left) => {}
            None => return Err(ArchiveError::NotFound("mark of its owner".to_owned()).into()),
            // The server has done an older write late, or not all of it know the last one yet
            Some(found) if owned.record.marks.contains(&found) => {
                owned.archive.mark_write(work.mark).await?;
                // Another cluster can have taken it over right before that, and nobody would have
                // noticed: it has all of its time again
                if let Some(now) = work.owned.borrow_mut().as_mut() {
                    now.since = Instant::now();
                }
                return Err(ArchiveError::Unavailable("it had an older owner again".to_owned()).into());
            }
            Some(_) => self.archive_leave(&owned.archive, &owned.record).await?,
        }
        // Unless this process has taken it over again meanwhile
        let is_same = |now: &mut Owned| now.since == owned.since;
        _ = work.owned.borrow_mut().take_if(is_same);
        Err(Error::NotMine)
    }
}
