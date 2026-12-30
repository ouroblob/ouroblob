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

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::cluster_view::ClusterView;

/// How many records are listed at once.
const PAGE: usize = 1000;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Looks at the copies of all chunks if that was a while ago or more shelves are gone,
    /// and repairs them. Also deletes the parts that belong to nothing.
    pub(crate) async fn repair_all(&self, view: &ClusterView) -> Result<(), Error> {
        let (now, lost) = (Instant::now(), self.shelves.lost());
        let is_done = |(at, known): &(Instant, BTreeSet<_>)| {
            at.elapsed() < self.options.repair_interval && lost.is_subset(known)
        };
        if self.walked.borrow().as_ref().is_some_and(is_done) {
            return Ok(());
        }
        self.catalog.part_clean(self.options.min_age).await?;
        for (bucket, record) in self.catalog.bucket_list().await? {
            let replicas = record.replicas as usize;
            // First, as an upload can become an object in the meantime
            self.uploads_repair(view, &bucket, replicas).await?;
            self.objects_repair(view, &bucket, replicas).await?;
        }
        self.walked.replace(Some((now, lost)));
        Ok(())
    }

    async fn uploads_repair(&self, view: &ClusterView, bucket: &str, replicas: usize) -> Result<(), Error> {
        let mut last: Option<Upload> = None;
        loop {
            let after = last.as_ref().map(|upload| (upload.name.as_str(), upload.id));
            let mut page = self.catalog.upload_list(bucket, "", after, PAGE).await?;
            for upload in &page {
                match self.upload_repair(view, bucket, upload, replicas).await {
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

    async fn upload_repair(
        &self,
        view: &ClusterView,
        bucket: &str,
        upload: &Upload,
        replicas: usize,
    ) -> Result<(), Error> {
        let mut last = 0;
        loop {
            let page = self.catalog.part_list(bucket, &upload.name, upload.id, last, PAGE).await?;
            for (number, record) in page.iter().filter(|(_, record)| self.is_settled(record.created_ms)) {
                let owner = ChunkOwner::part(upload.id, *number)?;
                self.chunks_repair(view, &owner, &record.part.chunks, replicas).await;
            }
            match page.last() {
                Some((number, _)) if page.len() == PAGE => last = *number,
                _ => return Ok(()),
            }
        }
    }

    async fn objects_repair(&self, view: &ClusterView, bucket: &str, replicas: usize) -> Result<(), Error> {
        let mut after = Some(String::new());
        while let Some(start) = after {
            let page = self.catalog.object_list(bucket, "", "", &start, PAGE).await?;
            for (name, object) in &page.objects {
                self.object_repair(view, &ChunkOwner::object(bucket, name)?, object, replicas).await?;
            }
            after = page.next;
        }
        Ok(())
    }

    async fn object_repair(
        &self,
        view: &ClusterView,
        owner: &ChunkOwner,
        object: &ObjectRecord,
        replicas: usize,
    ) -> Result<(), Error> {
        if !self.is_settled(object.created_ms) {
            return Ok(());
        }
        let (upload, parts) = match &object.contents {
            Contents::Chunks(chunks) => {
                self.chunks_repair(view, owner, chunks, replicas).await;
                return Ok(());
            }
            Contents::Parts { upload, parts } => (*upload, parts),
        };
        for part in parts {
            // It is gone if the object is
            if let Some(record) = self.catalog.part_get(upload, part, Read::Fresh).await? {
                let owner = ChunkOwner::part(upload, part.number)?;
                self.chunks_repair(view, &owner, &record.part.chunks, replicas).await;
            }
        }
        Ok(())
    }

    /// Whether a record is so old that its writer knows about it, and doesn't look for
    /// what it has written any more.
    fn is_settled(&self, created_ms: u64) -> bool {
        let age = Duration::from_millis(now_ms().saturating_sub(created_ms));
        age >= self.options.repair_after
    }

    /// Repairs the chunks of a record. One that fails doesn't stop the others.
    async fn chunks_repair(&self, view: &ClusterView, owner: &ChunkOwner, chunks: &[Chunk], replicas: usize) {
        for chunk in chunks {
            if let Err(error) = self.chunk_repair(view, owner, chunk, replicas).await {
                self.note_problem();
                tracing::warn!(%owner, %error, "can't repair a chunk");
            }
        }
    }
}
