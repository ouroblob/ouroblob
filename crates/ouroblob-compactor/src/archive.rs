//! How old data moves into an archive, and how its space there is freed.
//!
//! An archive is a bucket of an S3 server, which has whole volumes. What is there counts as safe:
//! nobody makes copies of it. So a record gets a place there only once the whole chunk was read
//! back from it, and the copies on the nodes go away like all that is not used any more.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use bytes::Bytes;
use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob_archive::Archive;
use ouroblob_archive::Bucket;
use ouroblob_archive::BucketOptions;
use ouroblob_archive::Error as ArchiveError;
use ouroblob_catalog::ARCHIVE_FORMAT;
use ouroblob_catalog::ArchivePlace;
use ouroblob_catalog::ArchiveRecord;
use ouroblob_catalog::ArchivedVolume;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::MAX_MARKS;
use ouroblob_catalog::Read;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_shelf::VolumeBuilder;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::free::OVERHEAD;

/// How many records are listed at once.
const PAGE: usize = 1000;
/// How many objects, and how many parts of each, are looked at at the same time.
const LOOKUPS: usize = 16;
/// How many chunks are read at the same time, and how many records are changed.
const READS: usize = 4;
const CHANGES: usize = 32;
/// How many volumes are filled with what one look at the catalog has found, and with how many
/// chunks at most.
const VOLUMES: u64 = 64;
const MAX_CHUNKS: usize = 200_000;
/// How many bits of the id of a volume count the volumes since the archive was taken over. Those
/// before them are random, so two clusters with the same catalog never write the same name.
const COUNT_BITS: u32 = 24;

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
    /// How many volumes it has begun.
    volumes: Cell<u64>,
    owned: RefCell<Option<Owned>>,
    /// Since when nothing was used in a volume. The look at the catalog that has found it began
    /// then.
    unused: RefCell<HashMap<(ShelfId, VolumeId), Instant>>,
    /// The volumes with so little use that the rest should go into others.
    sparse: RefCell<BTreeSet<VolumeId>>,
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

/// What a look at the whole catalog has found.
struct Seen {
    began: Instant,
    began_ms: u64,
    /// Whether all records could be read. If not, nobody knows what is used.
    is_complete: bool,
    /// How many bytes are used of the volumes of the archive.
    used: HashMap<VolumeId, u64>,
    /// What should go into the archive, or into another volume there.
    old: Vec<Old>,
    /// Whether there is more of that.
    has_more: bool,
}

#[derive(Clone, Debug)]
struct Old {
    owner: ChunkOwner,
    chunk: Chunk,
}

impl Old {
    /// About what it takes in a volume.
    fn size(&self) -> u64 {
        self.chunk.length + self.owner.as_str().len() as u64 + OVERHEAD
    }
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
        let (owned, unused, sparse, is_too_old) = Default::default();
        let (mark, volumes) = (Uuid::new_v4(), Cell::default());
        let work = ArchiveWork { options, bucket, place, mark, volumes, owned, unused, sparse, is_too_old };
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
    /// Frees space in the archive, and moves what is old into it. Returns whether there is more
    /// to do at once.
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
        // First, as it would begin another archive if the record of this one is lost
        let began = Instant::now();
        self.guards_check(began).await?;
        let mut owned = self.archive_take(work).await?;
        self.archive_is_shared(work, &mut owned).await?;
        for record in self.again.call(async || self.catalog.archive_list().await).await? {
            self.shelves.add_archive(record.shelf);
        }
        let seen = self.archive_look(work, &owned).await?;
        self.guards_check(began).await?;
        if seen.is_complete {
            self.archive_free(work, &mut owned, &seen).await?;
        }

        // What is close to each other goes first, so that whole volumes and groups of the nodes
        // become empty, instead of a little of each
        let (mut old, mut volume, mut size) = (seen.old, Vec::new(), 0);
        old.sort_by_key(|old| old.chunk.offsets.first().copied());
        let mut has_moved = false;
        for chunk in old {
            size += chunk.size();
            volume.push(chunk);
            if size >= work.options.volume {
                self.archive_fill(work, &owned, std::mem::take(&mut volume)).await?;
                (size, has_moved) = (0, true);
            }
        }
        Ok(seen.has_more && has_moved)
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
            work.unused.take();
            work.sparse.take();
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
                // Another cluster can take it over right before that is done, and nobody would
                // notice: it has all of its time again. Also from before the write, as the server
                // can do it long after this has got no answer
                let wait_again = || {
                    if let Some(now) = work.owned.borrow_mut().as_mut() {
                        now.since = Instant::now();
                    }
                };
                wait_again();
                owned.archive.mark_write(work.mark).await?;
                wait_again();
                return Err(ArchiveError::Unavailable("it had an older owner again".to_owned()).into());
            }
            Some(_) => self.archive_leave(&owned.archive, &owned.record).await?,
        }
        // Unless this process has taken it over again meanwhile
        let is_same = |now: &mut Owned| now.since == owned.since;
        _ = work.owned.borrow_mut().take_if(is_same);
        Err(Error::NotMine)
    }

    /// Goes through the whole catalog.
    async fn archive_look(&self, work: &ArchiveWork, owned: &Owned) -> Result<Seen, Error> {
        let mut seen = Seen {
            began: Instant::now(),
            began_ms: now_ms(),
            is_complete: true,
            used: HashMap::new(),
            old: Vec::new(),
            has_more: false,
        };
        let shelf = owned.record.shelf;
        let note = |used: &mut HashMap<VolumeId, u64>, chunks: &[Chunk]| {
            for chunk in chunks {
                for offset in chunk.offsets.iter().filter(|offset| offset.shelf == shelf) {
                    *used.entry(offset.volume).or_default() += chunk.length + OVERHEAD;
                }
            }
        };

        // All parts, also those of objects and of uploads that somebody completes now
        let mut last = None;
        loop {
            let page = match self.again.call(async || self.catalog.part_chunks(last, PAGE).await).await {
                Ok(page) => page,
                Err(error @ CatalogError::Meta(MetaError::Invalid { .. })) => {
                    self.note_problem();
                    tracing::error!(%error, "can't read a part, so nothing in the archive is deleted");
                    seen.is_complete = false;
                    break;
                }
                Err(error) => return Err(error.into()),
            };
            page.iter().for_each(|(.., chunks)| note(&mut seen.used, chunks));
            match page.last() {
                Some((upload, number, _)) if page.len() == PAGE => last = Some((*upload, *number)),
                _ => break,
            }
        }

        // The objects
        let sparse = work.sparse.borrow().clone();
        let most = VOLUMES * work.options.volume;
        let mut size = 0;
        let buckets = self.all_buckets().await?;
        seen.is_complete &= buckets.damaged.is_empty();
        for (_, bucket) in buckets.found {
            let mut start = None;
            loop {
                let walk = async || self.catalog.object_walk(bucket.id, start.as_deref(), PAGE).await;
                let page = self.again.call(walk).await?;
                seen.is_complete &= page.damaged.is_empty();
                let chunks = page.found.iter().map(async |(name, object)| {
                    let (upload, parts) = match &object.contents {
                        Contents::Chunks(chunks) => {
                            let owner = ChunkOwner::object(bucket.id, name)?;
                            return Ok::<_, Error>((object, true, vec![(owner, chunks.clone())]));
                        }
                        Contents::Parts { upload, parts } => (*upload, parts),
                    };
                    let find = async |part| {
                        let find = async || self.catalog.part_get(upload, part, Read::Fresh).await;
                        // It may be deleted or damaged by now
                        Ok::<_, Error>(self.again.call(find).await.unwrap_or_default().map(|found| {
                            let owner = ChunkOwner::part(upload, part.number);
                            owner.map(|owner| (owner, found.part.chunks))
                        }))
                    };
                    let found: Vec<_> = stream::iter(parts).map(find).buffered(LOOKUPS).try_collect().await?;
                    let found = found.into_iter().flatten().collect::<Result<_, _>>()?;
                    Ok((object, false, found))
                });
                let mut chunks = pin!(stream::iter(chunks).buffered(LOOKUPS));
                while let Some(found) = chunks.next().await {
                    let (object, is_whole, found) = found?;
                    let age = Duration::from_millis(seen.began_ms.saturating_sub(object.created_ms));
                    let is_old =
                        work.options.after.is_some_and(|after| age >= after.max(self.options.settle_time));
                    for (owner, chunks) in found {
                        // The parts are noted already
                        if is_whole {
                            note(&mut seen.used, &chunks);
                        }
                        for chunk in chunks {
                            let is_wanted = match chunk.offsets[..] {
                                [offset] if offset.shelf == shelf => sparse.contains(&offset.volume),
                                _ => is_old && !self.is_archived(&chunk),
                            };
                            if !is_wanted {
                                continue;
                            }
                            if size >= most || seen.old.len() >= MAX_CHUNKS {
                                seen.has_more = true;
                                continue;
                            }
                            let old = Old { owner: owner.clone(), chunk };
                            size += old.size();
                            seen.old.push(old);
                        }
                    }
                }
                start = page.next;
                if start.is_none() {
                    break;
                }
            }
        }
        Ok(seen)
    }

    /// Deletes the volumes of the archive in which nothing is used any more, and what was left
    /// when somebody was stopped. Finds those with little use.
    async fn archive_free(&self, work: &ArchiveWork, owned: &mut Owned, seen: &Seen) -> Result<(), Error> {
        let (shelf, archive) = (owned.record.shelf, owned.archive.clone());
        let list = async || self.catalog.archived_list(shelf).await;
        let (mut sparse, mut unused, mut changed) = (BTreeSet::new(), Vec::new(), Vec::new());
        for volume in self.again.call(list).await? {
            // Whoever writes one can use it for as long as that. Its first chunk was not older
            if !self.is_older(volume.created_ms, seen.began_ms) {
                continue;
            }
            let mut all = work.unused.borrow_mut();
            match seen.used.get(&volume.id) {
                Some(used) => {
                    all.remove(&(shelf, volume.id));
                    // As after a backup of the catalog was put back
                    if volume.unused_ms.is_some() {
                        changed.push(ArchivedVolume { unused_ms: None, ..volume });
                    }
                    let length = volume.length.unwrap_or_default();
                    if (*used as f64) < self.options.max_used * length as f64 {
                        sparse.insert(volume.id);
                    }
                }
                None => {
                    // Not at once, for those who read what they have just looked up
                    let since = *all.entry((shelf, volume.id)).or_insert(seen.began);
                    if seen.began.duration_since(since) >= self.options.delete_delay {
                        unused.push(volume);
                    }
                    if volume.unused_ms.is_none() {
                        changed.push(ArchivedVolume { unused_ms: Some(seen.began_ms), ..volume });
                    }
                }
            }
        }
        work.sparse.replace(sparse);
        for volume in changed {
            self.again.call(async || self.catalog.archived_change(shelf, volume).await).await?;
        }
        // From the time in the catalog, so that it doesn't begin again with each process
        let keep = u64::try_from(work.options.keep.as_millis()).unwrap_or(u64::MAX);
        unused.retain(|volume| {
            volume.unused_ms.map_or(keep == 0, |since| seen.began_ms.saturating_sub(since) >= keep)
        });

        // The parts of volumes that nobody will finish
        let prefix = archive.prefix();
        let is_old = |at: SystemTime| at.elapsed().is_ok_and(|age| age >= self.options.min_age);
        let mut uploads = work.bucket.uploads(prefix).await?.uploads;
        uploads.retain(|upload| is_old(upload.started));
        // Volumes that have no note get one, and go away like others. A server can finish one long
        // after it was asked to, and so after it was deleted
        let mut after = String::new();
        loop {
            let page = work.bucket.list(prefix, &after).await?;
            let known: HashSet<_> =
                self.again.call(list).await?.into_iter().map(|volume| volume.id).collect();
            for object in &page.objects {
                let Some(id) = archive.parse_volume(&object.name) else { continue };
                if is_old(object.written) && !known.contains(&id) {
                    tracing::info!(%shelf, volume = %id, "found a volume of the archive that nobody knows");
                    self.again.call(async || self.catalog.archived_create(shelf, id).await).await?;
                }
            }
            match page.objects.last() {
                Some(last) if page.has_more => after.clone_from(&last.name),
                _ => break,
            }
        }
        // Only after all was listed that is deleted now: what another cluster writes once it has
        // taken over is not among that. Again after a while, as this process may stand still
        let mut checked = None::<Stopwatch>;
        let mut may_delete = async || {
            // What refers to it may be lost
            self.guards_check(seen.began).await?;
            if checked.is_none_or(|checked| checked.elapsed() >= work.options.watch) {
                let now = Stopwatch::start();
                self.archive_check(work, owned).await?;
                // Another cluster has some time to notice that this one has the archive. Only now,
                // as that begins again when the mark was written again
                if self.archive_waits() != Some(Duration::ZERO) {
                    return Ok(false);
                }
                if self.archive_is_shared(work, owned).await? {
                    // It would only write more
                    work.sparse.take();
                    return Ok(false);
                }
                checked = Some(now);
            }
            Ok::<_, Error>(true)
        };
        for upload in uploads {
            if !may_delete().await? {
                return Ok(());
            }
            work.bucket.upload_abort(&upload.name, &upload.id).await?;
        }
        for volume in unused {
            if !may_delete().await? {
                return Ok(());
            }
            // Its note goes last, as nobody would know of it otherwise
            work.bucket.delete(&archive.volume_name(volume.id)).await?;
            self.again.call(async || self.catalog.archived_delete(shelf, volume.id).await).await?;
            work.unused.borrow_mut().remove(&(shelf, volume.id));
            self.count(|numbers| numbers.archived_freed += 1);
            tracing::debug!(%shelf, volume = %volume.id, "deleted a volume of the archive");
        }
        Ok(())
    }

    /// Whether something was so old at that time that nobody can begin to use it any more.
    fn is_older(&self, created_ms: u64, at_ms: u64) -> bool {
        u128::from(at_ms.saturating_sub(created_ms)) >= self.options.min_age.as_millis()
    }

    /// Writes one volume with these chunks, reads it back, and changes the records.
    async fn archive_fill(&self, work: &ArchiveWork, owned: &Owned, old: Vec<Old>) -> Result<(), Error> {
        self.archive_check(work, owned).await?;
        let shelf = owned.record.shelf;
        // From before its note, as that says from when on it can be deleted
        let started = Stopwatch::start();
        let volume = loop {
            let count = work.volumes.replace(work.volumes.get() + 1);
            let id =
                (work.mark.as_u64_pair().0 >> COUNT_BITS << COUNT_BITS) | (count & ((1 << COUNT_BITS) - 1));
            let create = async || self.catalog.archived_create(shelf, VolumeId::new(id)).await;
            // If only the answer got lost, it is another one
            if let Some(volume) = self.again.call(create).await? {
                break volume;
            }
        };
        let name = owned.archive.volume_name(volume.id);
        let mut upload = work.bucket.upload(&name).await?;
        let write = async {
            let (mut builder, header) = VolumeBuilder::new(shelf, owned.record.uuid, volume.id);
            upload.write(header).await?;
            let chunks = old.into_iter().map(|old| async move {
                let _slot = self.chunk_slots.take().await;
                let data = match old.chunk.offsets[..] {
                    [offset] if offset.shelf == shelf => {
                        let (length, crc) = (old.chunk.length, old.chunk.crc32c);
                        owned.archive.chunk_read(offset, length, crc, 0..length).await.map_err(Error::from)
                    }
                    _ => self.chunk_fetch(&old.chunk).await,
                };
                (old, data)
            });
            let mut chunks = pin!(stream::iter(chunks).buffered(READS));
            let mut placed = Vec::new();
            while let Some((old, data)) = chunks.next().await {
                let data = match data {
                    Ok(data) => data,
                    // The others can go
                    Err(error) => {
                        self.note_problem();
                        tracing::warn!(owner = %old.owner, %error, "can't read a chunk that should go into the archive");
                        continue;
                    }
                };
                let owner = Bytes::copy_from_slice(old.owner.as_str().as_bytes());
                let added = builder.chunk(owner, data, old.chunk.crc32c);
                let (place, bytes) = added.map_err(|error| Error::Node(error.to_string()))?;
                for bytes in bytes {
                    upload.write(bytes).await?;
                }
                placed.push((old, place));
                self.check_is_new(started)?;
            }
            let (end, _) = builder.finish();
            for bytes in end {
                upload.write(bytes).await?;
            }
            Ok::<_, Error>(placed)
        };
        let placed = match write.await {
            Ok(placed) if !placed.is_empty() => placed,
            // If this fails as well, it is found later
            result => {
                _ = upload.abort().await;
                return result.map(drop);
            }
        };
        let length = upload.finish().await?;

        // Soon the archive has the only copy
        let check = |(old, place): &(Old, Offset)| {
            let (length, crc, place) = (old.chunk.length, old.chunk.crc32c, *place);
            async move { owned.archive.chunk_read(place, length, crc, 0..length).await.map(drop) }
        };
        stream::iter(&placed).map(check).buffer_unordered(READS).try_collect::<()>().await?;
        self.archive_check(work, owned).await?;

        let count = placed.len();
        let change = async |(old, place): (Old, Offset)| {
            // Whoever stands still for long wakes up when others may have deleted the volume. It has
            // as much time as for a volume on a node
            let limit = self.options.max_write_time;
            let offsets = &old.chunk.offsets;
            let change =
                async || self.catalog.chunk_archive(&old.owner, offsets, place, started, limit).await;
            // If it isn't so, the chunk was deleted or moved
            if self.again.call(change).await? {
                self.count(|numbers| numbers.bytes_archived += old.chunk.length);
            }
            Ok::<_, Error>(())
        };
        stream::iter(placed).map(change).buffer_unordered(CHANGES).try_collect::<()>().await?;
        let done = ArchivedVolume { length: Some(length), ..volume };
        self.again.call(async || self.catalog.archived_change(shelf, done).await).await?;
        self.count(|numbers| numbers.volumes_archived += 1);
        tracing::debug!(%shelf, volume = %volume.id, chunks = count, "moved a volume into the archive");
        Ok(())
    }
}
