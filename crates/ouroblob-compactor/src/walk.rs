//! How all chunks are found that the catalog lists.

use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_catalog::Upload;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::listed::ListedVolumes;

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
                self.records_clean().await;
                ListedVolumes::new(self.known.damaged())
            }
        };
        self.parts_note(&listed).await?;
        for (bucket, record) in self.catalog.bucket_list().await? {
            let walk = Walk {
                aim,
                lost,
                listed: &listed,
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
        if aim != Aim::LastCopies {
            self.note_listed(listed);
        }
        Ok(true)
    }

    /// Deletes the records that nobody can find any more. If it fails, all others are still
    /// looked at.
    async fn records_clean(&self) {
        let age = self.options.min_age;
        let results = [self.catalog.bucket_clean(age).await, self.catalog.part_clean(age).await];
        for error in results.into_iter().filter_map(Result::err) {
            self.note_problem();
            tracing::warn!(%error, "can't delete the records that belong to nothing");
        }
    }

    /// Does what can't wait. Returns whether to go on with the next page.
    async fn may_go_on(&self, walk: Walk<'_>) -> bool {
        self.pause().await;
        !self.are_more_lost(walk.lost)
    }

    /// Notes the chunks of all parts. A list of uploads leaves out those that somebody has
    /// begun to complete, and may go on with.
    async fn parts_note(&self, listed: &ListedVolumes) -> Result<(), Error> {
        let mut last = None;
        while !listed.is_empty() {
            let page = self.catalog.part_chunks(last, PAGE).await?;
            page.iter().for_each(|(.., chunks)| listed.note(chunks));
            match page.last() {
                Some((upload, number, _)) if page.len() == PAGE => last = Some((*upload, *number)),
                _ => return Ok(()),
            }
        }
        Ok(())
    }

    async fn uploads_repair(&self, walk: Walk<'_>) -> Result<bool, Error> {
        let mut last: Option<Upload> = None;
        while self.may_go_on(walk).await {
            let after = last.as_ref().map(|upload| (upload.name.as_str(), Some(upload.id)));
            let mut page = self.catalog.upload_list(walk.bucket, "", after, PAGE).await?;
            for upload in &page {
                match self.upload_repair(walk, upload).await {
                    // It was completed or aborted
                    Ok(()) | Err(Error::Catalog(CatalogError::NoSuchUpload { .. })) => {}
                    Err(error) => return Err(error),
                }
            }
            if page.len() < PAGE {
                return Ok(true);
            }
            last = page.pop();
        }
        Ok(false)
    }

    async fn upload_repair(&self, walk: Walk<'_>, upload: &Upload) -> Result<(), Error> {
        let mut last = 0;
        loop {
            let page = self.catalog.part_list(walk.bucket, &upload.name, upload.id, last, PAGE).await?;
            for (number, record) in &page {
                let owner = ChunkOwner::part(upload.id, *number)?;
                self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
            }
            match page.last() {
                Some((number, _)) if page.len() == PAGE => last = *number,
                _ => return Ok(()),
            }
        }
    }

    async fn objects_repair(&self, walk: Walk<'_>) -> Result<bool, Error> {
        let mut after = Some(String::new());
        while let Some(start) = after {
            if !self.may_go_on(walk).await {
                return Ok(false);
            }
            let page = self.catalog.object_list(walk.bucket, "", "", &start, PAGE).await?;
            let repairs = page.objects.iter().map(|(name, object)| async move {
                let owner = ChunkOwner::object(walk.bucket_id, name)?;
                if !self.object_repair(walk, &owner, object).await?
                    && walk.aim == Aim::All
                    && self.catalog.object_drop_empty(walk.bucket, name, self.options.min_age).await?
                {
                    let (bucket, id) = (walk.bucket, object.id);
                    tracing::warn!(bucket, name, %id, "deleted an object that had lost all its parts");
                }
                Ok::<_, Error>(())
            });
            pin!(stream::iter(repairs).buffer_unordered(OBJECTS)).try_collect::<()>().await?;
            after = page.next;
        }
        Ok(true)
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
            // It is gone if the object is
            if let Some(record) = self.catalog.part_get(upload, part, Read::Fresh).await? {
                has_any = true;
                let owner = ChunkOwner::part(upload, part.number)?;
                self.chunks_repair(walk, &owner, &record.part.chunks, record.created_ms).await;
            }
        }
        Ok(has_any)
    }

    /// Whether a record is so old that its writer knows about it, and doesn't look for
    /// what it has written any more.
    fn is_settled(&self, created_ms: u64) -> bool {
        let age = Duration::from_millis(now_ms().saturating_sub(created_ms));
        age >= self.options.repair_after
    }

    /// Repairs the chunks of a record. One that fails doesn't stop the others.
    async fn chunks_repair(&self, walk: Walk<'_>, owner: &ChunkOwner, chunks: &[Chunk], created_ms: u64) {
        walk.listed.note(chunks);
        if walk.aim == Aim::List || !self.is_settled(created_ms) {
            return;
        }
        // Those in groups are restored, so they need no copies
        let is_grouped = |chunk: &&Chunk| {
            chunk.offsets.iter().any(|offset| self.survey.borrow().is_grouped(VolumeKey::from(*offset)))
        };
        let is_meant = |chunk: &&Chunk| walk.aim == Aim::All || self.copies_left(chunk) <= 1;
        for chunk in chunks.iter().filter(|chunk| !is_grouped(chunk) && is_meant(chunk)) {
            // The next walk begins at once if this ends early
            if self.copies_left(chunk) < walk.replicas && !self.may_go_on(walk).await {
                return;
            }
            if let Err(error) = self.chunk_repair(owner, chunk, walk.replicas).await {
                self.note_problem();
                tracing::warn!(%owner, %error, "can't repair a chunk");
            }
        }
    }
}
