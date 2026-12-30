//! How all chunks are found that the catalog lists.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::future::select;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::free::PAUSE_EVERY;
use crate::survey::Known;

/// How many records are listed at once.
const PAGE: usize = 1000;
/// How many objects are looked at at the same time.
const OBJECTS: usize = 8;

/// What to do with the chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Aim {
    /// Repair those with only one copy left.
    LastCopies,
    /// Repair nothing, and only find out what the damaged volumes have.
    List,
    /// Repair all that need it, and find out what the damaged volumes have.
    All,
}

/// What is the same for all that is found in a bucket.
#[derive(Clone, Copy, Debug)]
struct Walk<'a> {
    aim: Aim,
    /// The shelves that were lost when it began.
    lost: &'a BTreeSet<ShelfId>,
    listed: &'a ListedVolumes,
    /// Whether all records could be read so far.
    is_complete: &'a Cell<bool>,
    /// How many chunks have too few copies, as there are no nodes for more.
    short: &'a Cell<u64>,
    bucket: &'a str,
    bucket_id: Uuid,
    /// How many copies its chunks should have.
    replicas: usize,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Looks at the copies of all chunks, and repairs them. Also deletes the parts that belong
    /// to nothing. Returns whether it got to the end before more shelves than these were
    /// `lost`.
    pub(crate) async fn walk(&self, aim: Aim, lost: &BTreeSet<ShelfId>) -> Result<bool, Error> {
        let listed = match aim {
            Aim::LastCopies => ListedVolumes::default(),
            Aim::List => ListedVolumes::new(self.known.damaged()),
            Aim::All => {
                self.records_clean(lost).await;
                ListedVolumes::new(self.known.damaged())
            }
        };
        let is_complete = Cell::new(self.parts_note(&listed).await?);
        let short = Cell::new(0);
        for (bucket, record) in self.again.call(async || self.catalog.bucket_list().await).await? {
            let walk = Walk {
                aim,
                lost,
                listed: &listed,
                is_complete: &is_complete,
                short: &short,
                bucket: &bucket,
                bucket_id: record.id,
                replicas: record.replicas as usize,
            };
            // First, as an upload can become an object in the meantime
            let is_done = aim == Aim::List || self.uploads_repair(walk).await?;
            if !is_done || !self.objects_repair(walk).await? {
                return Ok(false);
            }
        }
        if short.get() > 0 {
            let chunks = short.get();
            tracing::warn!(chunks, "there are too few nodes with room for all copies of some chunks");
        }
        // One that can't be read may list anything
        if aim != Aim::LastCopies && is_complete.get() {
            self.note_listed(listed);
        }
        Ok(true)
    }

    /// Deletes the records that nobody can find any more. If it fails, all others are still
    /// looked at. It stops when more shelves than these are `lost`.
    async fn records_clean(&self, lost: &BTreeSet<ShelfId>) {
        let clean = async {
            let age = self.options.min_age;
            let results = [self.catalog.bucket_clean(age).await, self.catalog.part_clean(age).await];
            for error in results.into_iter().filter_map(Result::err) {
                self.note_problem();
                tracing::warn!(%error, "can't delete the records that belong to nothing");
            }
        };
        let watch = async {
            while !self.are_more_lost(lost) {
                sleep(PAUSE_EVERY).await;
                self.pause().await;
            }
        };
        select(pin!(clean), pin!(watch)).await;
    }

    /// Notes that a record can't be read. The others are still looked at.
    fn note_unread(&self, walk: Walk<'_>, error: &CatalogError) {
        walk.is_complete.set(false);
        self.note_problem();
        tracing::error!(bucket = walk.bucket, %error, "can't read a record, so nobody looks after its data");
    }

    /// Returns nothing if a record can't be read, which is noted. Other errors stop a walk.
    fn unless_unread<T>(&self, walk: Walk<'_>, read: Result<T, CatalogError>) -> Result<Option<T>, Error> {
        match read {
            Ok(found) => Ok(Some(found)),
            Err(error @ CatalogError::Meta(MetaError::Invalid { .. })) => {
                self.note_unread(walk, &error);
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Does what can't wait. Returns whether to go on with the next page.
    async fn may_go_on(&self, walk: Walk<'_>) -> bool {
        self.pause().await;
        !self.are_more_lost(walk.lost)
    }

    /// Notes the chunks of all parts. A list of uploads leaves out those that somebody has
    /// begun to complete, and may go on with. Returns whether all could be read.
    async fn parts_note(&self, listed: &ListedVolumes) -> Result<bool, Error> {
        let mut last = None;
        while !listed.is_empty() {
            self.pause().await;
            let page = match self.again.call(async || self.catalog.part_chunks(last, PAGE).await).await {
                Ok(page) => page,
                Err(error @ CatalogError::Meta(MetaError::Invalid { .. })) => {
                    self.note_problem();
                    tracing::error!(%error, "can't read a part, so nobody knows what is used");
                    return Ok(false);
                }
                Err(error) => return Err(error.into()),
            };
            page.iter().for_each(|(.., chunks)| listed.note(chunks));
            match page.last() {
                Some((upload, number, _)) if page.len() == PAGE => last = Some((*upload, *number)),
                _ => break,
            }
        }
        Ok(true)
    }

    async fn uploads_repair(&self, walk: Walk<'_>) -> Result<bool, Error> {
        let mut start = None;
        while self.may_go_on(walk).await {
            let list = async || self.catalog.upload_walk(walk.bucket_id, start.as_deref(), PAGE).await;
            let page = self.again.call(list).await?;
            page.damaged.iter().for_each(|error| self.note_unread(walk, error));
            for upload in &page.found {
                self.upload_repair(walk, upload.id).await?;
            }
            if page.next.is_none() {
                return Ok(true);
            }
            start = page.next;
        }
        Ok(false)
    }

    async fn upload_repair(&self, walk: Walk<'_>, upload: Uuid) -> Result<(), Error> {
        let mut start = None;
        loop {
            let list = async || self.catalog.part_walk(upload, start.as_deref(), PAGE).await;
            let page = self.again.call(list).await?;
            page.damaged.iter().for_each(|error| self.note_unread(walk, error));
            for (number, record) in &page.found {
                let owner = ChunkOwner::part(upload, *number)?;
                self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
            }
            if page.next.is_none() {
                return Ok(());
            }
            start = page.next;
        }
    }

    async fn objects_repair(&self, walk: Walk<'_>) -> Result<bool, Error> {
        let mut start = None;
        loop {
            if !self.may_go_on(walk).await {
                return Ok(false);
            }
            let list = async || self.catalog.object_walk(walk.bucket_id, start.as_deref(), PAGE).await;
            let page = self.again.call(list).await?;
            page.damaged.iter().for_each(|error| self.note_unread(walk, error));
            let repairs = page.found.iter().map(|(name, object)| async move {
                let owner = ChunkOwner::object(walk.bucket_id, name)?;
                if self.object_repair(walk, &owner, object).await? || walk.aim != Aim::All {
                    return Ok(());
                }
                let age = self.options.min_age;
                let drop = async || self.catalog.object_drop_empty(walk.bucket, name, age).await;
                if self.unless_unread(walk, self.again.call(drop).await)?.unwrap_or(false) {
                    let (bucket, id) = (walk.bucket, object.id);
                    tracing::warn!(bucket, name, %id, "deleted an object that had lost all its parts");
                }
                Ok::<_, Error>(())
            });
            pin!(stream::iter(repairs).buffer_unordered(OBJECTS)).try_collect::<()>().await?;
            if page.next.is_none() {
                return Ok(true);
            }
            start = page.next;
        }
    }

    /// Repairs the chunks of an object. Returns whether it has any part.
    async fn object_repair(
        &self,
        walk: Walk<'_>,
        owner: &ChunkOwner,
        object: &ObjectRecord,
    ) -> Result<bool, Error> {
        let (upload, parts) = match &object.contents {
            Contents::Chunks(chunks) => {
                self.chunks_repair(walk, owner, chunks, object.created_ms).await;
                return Ok(true);
            }
            // The parts are noted already
            Contents::Parts { .. } if walk.aim == Aim::List => return Ok(true),
            Contents::Parts { upload, parts } => (*upload, parts),
        };
        let mut has_any = false;
        for part in parts {
            let get = async || self.catalog.part_get(upload, part, Read::Fresh).await;
            let found = self.unless_unread(walk, self.again.call(get).await)?;
            // It is gone if the object is
            has_any |= !matches!(found, Some(None));
            if let Some(Some(record)) = found {
                let owner = ChunkOwner::part(upload, part.number)?;
                self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
            }
        }
        Ok(has_any)
    }

    /// Whether a record is so old that its writer knows about it, and has written all copies
    /// that it is going to.
    fn is_settled(&self, created_ms: u64) -> bool {
        let age = Duration::from_millis(now_ms().saturating_sub(created_ms));
        age >= self.options.settle_time
    }

    /// Repairs the chunks of a record. One that fails doesn't stop the others.
    async fn chunks_repair(&self, walk: Walk<'_>, owner: &ChunkOwner, chunks: &[Chunk], created_ms: u64) {
        walk.listed.note(chunks);
        if walk.aim == Aim::List {
            return;
        }
        if !self.is_settled(created_ms) {
            let mut offsets = chunks.iter().flat_map(|chunk| &chunk.offsets);
            if offsets.any(|offset| self.survey.borrow().is_abandoned(VolumeKey::from(*offset))) {
                self.has_young.set(true);
            }
            return;
        }
        // Those in groups are restored, so they need no copies
        let is_grouped = |chunk: &&Chunk| {
            chunk.offsets.iter().any(|offset| self.survey.borrow().is_grouped(VolumeKey::from(*offset)))
        };
        // The clock of whoever has written it may not be right
        let margin = u64::try_from(self.options.repair_after.as_millis()).unwrap_or(u64::MAX);
        let written_ms = created_ms.saturating_add(margin);
        let is_meant = |chunk: &&Chunk| walk.aim == Aim::All || self.copies_left(chunk, written_ms) <= 1;
        for chunk in chunks.iter().filter(|chunk| !is_grouped(chunk) && is_meant(chunk)) {
            // The next walk begins at once if this ends early
            if self.copies_left(chunk, written_ms) < walk.replicas && !self.may_go_on(walk).await {
                return;
            }
            match self.chunk_repair(owner, (chunk, written_ms), walk.replicas).await {
                Ok(true) => {}
                Ok(false) => {
                    self.note_problem();
                    walk.short.set(walk.short.get() + 1);
                }
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(%owner, %error, "can't repair a chunk");
                }
            }
        }
    }
}

/// Finds out which of some volumes no record of the catalog lists.
///
/// They must have been old enough before it begins that no new record can list them. A
/// chunk that a record lists goes to no other record, so each record must be seen once.
#[derive(Debug, Default)]
pub(crate) struct ListedVolumes(RefCell<BTreeMap<VolumeKey, bool>>);

impl ListedVolumes {
    pub(crate) fn new(volumes: Vec<VolumeKey>) -> Self {
        Self(RefCell::new(volumes.into_iter().map(|volume| (volume, false)).collect()))
    }

    /// Whether nobody wants to know anything.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }

    /// Notes the chunks of a record.
    pub(crate) fn note(&self, chunks: &[Chunk]) {
        let mut volumes = self.0.borrow_mut();
        if volumes.is_empty() {
            return;
        }
        for offset in chunks.iter().flat_map(|chunk| &chunk.offsets) {
            if let Some(is_listed) = volumes.get_mut(&VolumeKey::from(*offset)) {
                *is_listed = true;
            }
        }
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Notes what was found out about damaged volumes once all records were seen.
    pub(crate) fn note_listed(&self, listed: ListedVolumes) {
        for (volume, is_listed) in listed.0.into_inner() {
            let since = match self.known.get(volume) {
                Some(Known::Damaged { unlisted_since: Some(since), .. }) => since,
                _ => Instant::now(),
            };
            let known = Known::Damaged {
                unlisted_since: (!is_listed).then_some(since),
                is_unused: !is_listed && since.elapsed() >= self.options.delete_delay,
            };
            self.known.set(volume, known);
        }
        self.listed.set(Some(Instant::now()));
    }

    /// Whether another look at the whole catalog can tell that a damaged volume isn't used.
    pub(crate) fn is_list_due(&self) -> bool {
        self.listed.get().is_none_or(|at| at.elapsed() >= self.options.delete_delay)
            && self.known.damaged().iter().any(|volume| {
                matches!(self.known.get(*volume), Some(Known::Damaged { is_unused: false, .. }))
            })
    }
}
