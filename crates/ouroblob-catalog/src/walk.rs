//! What is done by whoever goes through everything there is.

use std::collections::BTreeSet;
use std::time::Duration;

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Chunk;
use crate::Contents;
use crate::Error;
use crate::Read;
use crate::RecordCatalog;
use crate::encoding::decode_object;
use crate::encoding::decode_part;
use crate::encoding::invalid;
use crate::key;

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn bucket_clean(&self) -> Result<usize, Error> {
        let mut buckets = self.bucket_ids().await?;
        let mut deleted = 0;
        for all in [key::UPLOADS, key::OBJECTS] {
            let (mut start, end) = (all.to_owned(), key::after(all));
            while let Some(first) = self.store.record_scan(&start, &end, 1).await?.pop() {
                let bucket =
                    key::bucket_of(all, &first.key).ok_or_else(|| invalid(&first.key, "it has no bucket"))?;
                if !buckets.contains(&bucket) {
                    // Only now: a bucket is there before anything in it, and no id comes back
                    buckets = self.bucket_ids().await?;
                }
                if !buckets.contains(&bucket) {
                    deleted += self.uploads_delete(bucket).await? + self.objects_delete(bucket).await?;
                }
                start = key::after(&format!("{all}{bucket}:"));
            }
        }
        Ok(deleted)
    }

    async fn bucket_ids(&self) -> Result<BTreeSet<Uuid>, Error> {
        Ok(self.bucket_list().await?.into_iter().map(|(_, bucket)| bucket.id).collect())
    }

    /// Deletes all uploads of a bucket that is gone, with their parts.
    async fn uploads_delete(&self, bucket: Uuid) -> Result<usize, Error> {
        let mut deleted = 0;
        let mut pages = self.pages(&key::uploads(bucket));
        while let Some(page) = pages.next().await? {
            for stored in page {
                let (name, upload) = key::parse_upload(bucket, &stored.key)
                    .ok_or_else(|| invalid(&stored.key, "it is not the key of an upload"))?;
                self.upload_clean(&key::object(bucket, &name)?, upload).await?;
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Deletes all objects of a bucket that is gone, with their parts.
    async fn objects_delete(&self, bucket: Uuid) -> Result<usize, Error> {
        let mut deleted = 0;
        let mut pages = self.pages(&key::objects(bucket));
        while let Some(page) = pages.next().await? {
            for stored in page {
                let object = decode_object(&stored.key, &stored.value)?;
                if self.store.record_delete(&stored.key, stored.version).await? {
                    self.object_clean(&stored.key, &object).await;
                    deleted += 1;
                }
            }
        }
        Ok(deleted)
    }

    pub(crate) async fn object_drop_empty(
        &self,
        bucket: &str,
        name: &str,
        min_age: Duration,
    ) -> Result<bool, Error> {
        key::check_name(name)?;
        let Some(bucket) = self.bucket_ref(bucket, Read::Fresh).await? else { return Ok(false) };
        let key = key::object(bucket.id, name)?;
        let Some(found) = self.object_find(&key).await? else { return Ok(false) };
        let Contents::Parts { upload, parts } = &found.object.contents else { return Ok(false) };
        let age = Duration::from_millis(now_ms().saturating_sub(found.object.created_ms));
        // Somebody may still take a young one back, or go on with its upload
        if age < min_age || self.upload_find(&key, *upload).await?.is_some() {
            return Ok(false);
        }
        for part in parts {
            let stored = self.part_find(&key::part(*upload, part.number)?).await?;
            if stored.is_some_and(|(stored, _)| stored.sealed(&part.etag).is_some()) {
                return Ok(false);
            }
        }
        // Only the one that was read
        Ok(self.store.record_delete(&key, found.stored.version).await?)
    }

    pub(crate) async fn part_chunks(
        &self,
        start_after: Option<(Uuid, u32)>,
        limit: usize,
    ) -> Result<Vec<(Uuid, u32, Vec<Chunk>)>, Error> {
        let start = match start_after {
            Some((upload, number)) => key::part(upload, number)? + "\0",
            None => key::PARTS.to_owned(),
        };
        let page = self.store.record_scan(&start, &key::after(key::PARTS), limit).await?;
        let mut parts = Vec::with_capacity(page.len());
        for stored in page {
            let part = decode_part(&stored.key, &stored.value)?;
            // Without this, the caller would not know that something is left out
            let (upload, number) = key::parse_part(&stored.key).ok_or_else(|| {
                let reason = "it is not the key of a part".to_owned();
                ouroblob_meta::Error::Invalid { key: stored.key.clone(), reason }
            })?;
            let chunks = part.versions.into_iter().flat_map(|version| version.record.part.chunks);
            parts.push((upload, number, chunks.collect()));
        }
        Ok(parts)
    }
}

#[cfg(test)]
#[path = "tests/walk.rs"]
mod tests;
