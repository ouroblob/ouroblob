//! How all chunks are found that the catalog lists.

use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_catalog::Upload;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::cluster_view::ClusterView;
use crate::listed::ListedVolumes;
use crate::survey::Survey;

/// How many records are listed at once.
const PAGE: usize = 1000;

/// What is the same for all that is found in a bucket.
#[derive(Clone, Copy, Debug)]
struct Walk<'a> {
    view: &'a ClusterView,
    survey: &'a Survey,
    listed: &'a ListedVolumes,
    bucket: &'a str,
    bucket_id: Uuid,
    /// How many copies its chunks should have.
    replicas: usize,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Looks at the copies of all chunks if that was a while ago or more shelves are gone,
    /// and repairs them. Also deletes the parts that belong to nothing.
    pub(crate) async fn repair_all(&self, view: &ClusterView, survey: &Survey) -> Result<(), Error> {
        let (now, lost) = (Instant::now(), self.shelves.lost());
        let is_done = |(at, known): &(Instant, BTreeSet<_>)| {
            at.elapsed() < self.options.repair_interval && lost.is_subset(known)
        };
        if self.walked.borrow().as_ref().is_some_and(is_done) {
            return Ok(());
        }
        self.catalog.part_clean(self.options.min_age).await?;
        let listed = ListedVolumes::new(self.known.damaged());
        self.parts_note(&listed).await?;
        for (bucket, record) in self.catalog.bucket_list().await? {
            let walk = Walk {
                view,
                survey,
                listed: &listed,
                bucket: &bucket,
                bucket_id: record.id,
                replicas: record.replicas as usize,
            };
            // First, as an upload can become an object in the meantime
            self.uploads_repair(walk).await?;
            self.objects_repair(walk).await?;
        }
        self.note_listed(listed);
        self.walked.replace(Some((now, lost)));
        Ok(())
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

    async fn uploads_repair(&self, walk: Walk<'_>) -> Result<(), Error> {
        let mut last: Option<Upload> = None;
        loop {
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
                return Ok(());
            }
            last = page.pop();
        }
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

    async fn objects_repair(&self, walk: Walk<'_>) -> Result<(), Error> {
        let mut after = Some(String::new());
        while let Some(start) = after {
            let page = self.catalog.object_list(walk.bucket, "", "", &start, PAGE).await?;
            for (name, object) in &page.objects {
                let owner = ChunkOwner::object(walk.bucket_id, name)?;
                if !self.object_repair(walk, &owner, object).await?
                    && self.catalog.object_drop_empty(walk.bucket, name, self.options.min_age).await?
                {
                    let (bucket, id) = (walk.bucket, object.id);
                    tracing::warn!(bucket, name, %id, "deleted an object that had lost all its parts");
                }
            }
            after = page.next;
        }
        Ok(())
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
        if !self.is_settled(created_ms) {
            return;
        }
        // Those in groups are restored, so they need no copies
        let is_grouped = |chunk: &&Chunk| {
            chunk.offsets.iter().any(|offset| walk.survey.grouped.contains_key(&VolumeKey::from(*offset)))
        };
        for chunk in chunks.iter().filter(|chunk| !is_grouped(chunk)) {
            if let Err(error) = self.chunk_repair(walk.view, owner, chunk, walk.replicas).await {
                self.note_problem();
                tracing::warn!(%owner, %error, "can't repair a chunk");
            }
        }
    }
}
