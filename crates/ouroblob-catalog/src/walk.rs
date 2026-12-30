//! What is done by whoever goes through everything there is.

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
use crate::encoding::decode_part;
use crate::key;

impl<S: Meta + Records> RecordCatalog<S> {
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
