//! What is done by whoever goes through everything there is.

use std::collections::BTreeSet;
use std::time::Duration;

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::BucketRecord;
use crate::Chunk;
use crate::ChunkOwner;
use crate::Contents;
use crate::Error;
use crate::Guards;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::Read;
use crate::RecordCatalog;
use crate::Upload;
use crate::Values;
use crate::WalkPage;
use crate::encoding::decode_bucket;
use crate::encoding::decode_object;
use crate::encoding::decode_part;
use crate::encoding::decode_upload;
use crate::encoding::invalid;
use crate::key;

/// What the start of a page begins with if it is one of the values of users. No key of a record does.
const VALUES: &str = "value:";

/// Returns whether something was written at least `min_age` ago. What has a time in the
/// future was not.
pub(crate) fn is_older(written_ms: u64, min_age: Duration) -> bool {
    let min_age = u64::try_from(min_age.as_millis()).unwrap_or(u64::MAX);
    now_ms().checked_sub(written_ms).is_some_and(|age| age >= min_age)
}

/// Returns when an object or upload was written last.
fn written_ms(all: &str, stored: &StoredRecord) -> Result<u64, Error> {
    if all == key::OBJECTS {
        return Ok(decode_object(&stored.key, &stored.value)?.created_ms);
    }
    let upload = decode_upload(&stored.key, &stored.value)?;
    let completing_ms = upload.completing.map_or(0, |completing| completing.since_ms);
    Ok(upload.record.created_ms.max(completing_ms).max(upload.aborted_ms.unwrap_or_default()))
}

/// The first record that can't be read, and that must not keep anybody from the others.
#[derive(Debug, Default)]
pub(crate) struct Unread(Option<Error>);

impl Unread {
    /// Returns nothing for a record that can't be read, and notes it. Other errors go on.
    pub(crate) fn skip<T>(&mut self, result: Result<T, Error>) -> Result<Option<T>, Error> {
        match result {
            Err(error @ Error::Meta(ouroblob_meta::Error::Invalid { .. })) => {
                self.0.get_or_insert(error);
                Ok(None)
            }
            result => result.map(Some),
        }
    }

    /// Tells about it, once all others are done.
    pub(crate) fn end<T>(self, result: T) -> Result<T, Error> {
        self.0.map_or(Ok(result), Err)
    }
}

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn bucket_clean(&self, min_age: Duration) -> Result<usize, Error> {
        // Only to leave out what is there. Nothing is deleted because it isn't in here
        let known = self.bucket_ids().await?;
        let (mut deleted, mut unread) = (0, Unread::default());
        for all in [key::UPLOADS, key::OBJECTS] {
            let (mut start, end) = (all.to_owned(), key::after(all));
            while let Some(first) = self.store.record_scan(&start, &end, 1).await?.pop() {
                let bucket =
                    key::bucket_of(all, &first.key).ok_or_else(|| invalid(&first.key, "it has no bucket"))?;
                if !known.contains(&bucket) {
                    deleted += self.leftovers_delete(all, bucket, min_age, &mut unread).await?;
                }
                start = key::after(&format!("{all}{bucket}:"));
            }
        }
        unread.end(deleted)
    }

    async fn bucket_ids(&self) -> Result<BTreeSet<Uuid>, Error> {
        Ok(self.bucket_list().await?.into_iter().map(|(_, bucket)| bucket.id).collect())
    }

    /// Deletes the old objects or uploads under the id of a bucket, if it is gone, with
    /// their parts. `all` is what the keys of either start with.
    async fn leftovers_delete(
        &self,
        all: &str,
        bucket: Uuid,
        min_age: Duration,
        unread: &mut Unread,
    ) -> Result<usize, Error> {
        let mut deleted = 0;
        let mut pages = self.pages(&format!("{all}{bucket}:"));
        while let Some(mut page) = pages.next().await? {
            for index in (0..page.len()).rev() {
                let written_ms = unread.skip(written_ms(all, &page[index]))?;
                if !written_ms.is_some_and(|written_ms| is_older(written_ms, min_age)) {
                    page.swap_remove(index);
                }
            }
            // Only after reading them: a bucket is there before anything in it, and no id
            // comes back
            if !page.is_empty() {
                // Before and after: its record may just be lost
                self.guards_check().await?;
                let is_there = self.bucket_ids().await?.contains(&bucket);
                self.guards_check().await?;
                if is_there {
                    break;
                }
            }
            for stored in page {
                let is_deleted = unread.skip(self.leftover_delete(all, bucket, stored).await)?;
                deleted += usize::from(is_deleted.unwrap_or(false));
            }
        }
        Ok(deleted)
    }

    async fn leftover_delete(&self, all: &str, bucket: Uuid, stored: StoredRecord) -> Result<bool, Error> {
        if all == key::UPLOADS {
            let (name, upload) = key::parse_upload(bucket, &stored.key)
                .ok_or_else(|| invalid(&stored.key, "it is not the key of an upload"))?;
            self.upload_clean(&key::object(bucket, &name)?, upload).await?;
            return Ok(true);
        }
        let object = decode_object(&stored.key, &stored.value)?;
        let deleted = self.store.record_delete(&stored.key, stored.version).await?;
        if deleted {
            self.object_clean(&stored.key, &object).await;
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
        // Before and after: they may just be lost
        self.guards_check().await?;
        for part in parts {
            let stored = self.part_find(&key::part(*upload, part.number)?).await?;
            if stored.is_some_and(|(stored, _)| stored.sealed(&part.etag).is_some()) {
                return Ok(false);
            }
        }
        self.guards_check().await?;
        // Only the one that was read
        Ok(self.store.record_delete(&key, found.stored.version).await?)
    }

    /// Reads up to `limit` records whose keys are at least `all`, and below `end`.
    pub(crate) async fn walk_page<T>(
        &self,
        (all, end): (&str, &str),
        start: Option<&str>,
        limit: usize,
        read: impl Fn(&StoredRecord) -> Result<T, Error>,
    ) -> Result<WalkPage<T>, Error> {
        let records = self.store.record_scan(start.unwrap_or(all), end, limit).await?;
        let last = records.last().filter(|_| records.len() == limit);
        let next = last.map(|record| format!("{}\0", record.key));
        let mut page = WalkPage { found: Vec::with_capacity(records.len()), damaged: Vec::new(), next };
        for record in &records {
            match read(record) {
                Ok(found) => page.found.push(found),
                Err(error) => page.damaged.push(error),
            }
        }
        Ok(page)
    }

    pub(crate) async fn bucket_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, BucketRecord)>, Error> {
        let read = |stored: &StoredRecord| {
            let name = stored.key[key::BUCKETS.len()..].to_owned();
            Ok((name, decode_bucket(&stored.key, &stored.value)?.record))
        };
        self.walk_page((key::BUCKETS, &key::after(key::BUCKETS)), start, limit, read).await
    }

    pub(crate) async fn object_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(String, ObjectRecord)>, Error> {
        let all = key::objects(bucket);
        let read = |stored: &StoredRecord| {
            Ok((key::decode_name(&stored.key[all.len()..]), decode_object(&stored.key, &stored.value)?))
        };
        self.walk_page((&all, &key::after(&all)), start, limit, read).await
    }

    pub(crate) async fn upload_walk(
        &self,
        bucket: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<Upload>, Error> {
        let read = |stored: &StoredRecord| {
            let found = decode_upload(&stored.key, &stored.value)?;
            let (name, id) = key::parse_upload(bucket, &stored.key)
                .ok_or_else(|| invalid(&stored.key, "it is not the key of an upload"))?;
            Ok((key::object(bucket, &name)?, name, id, found))
        };
        let all = key::uploads(bucket);
        let WalkPage { found, mut damaged, next } =
            self.walk_page((&all, &key::after(&all)), start, limit, read).await?;
        let mut uploads = Vec::with_capacity(found.len());
        for (object, name, id, found) in found {
            let is_going = match self.upload_is_going(&object, id, &found).await {
                Ok(is_going) => is_going,
                // Nobody can tell if its object can't be read, so its parts may be needed
                Err(error @ Error::Meta(ouroblob_meta::Error::Invalid { .. })) => {
                    damaged.push(error);
                    true
                }
                Err(error) => return Err(error),
            };
            if is_going {
                uploads.push(Upload { name, id, record: found.record });
            }
        }
        Ok(WalkPage { found: uploads, damaged, next })
    }

    pub(crate) async fn part_walk(
        &self,
        upload: Uuid,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(u32, PartRecord)>, Error> {
        let read = |stored: &StoredRecord| {
            let last = decode_part(&stored.key, &stored.value)?.versions.pop();
            let number = key::parse_part(&stored.key).map(|(_, number)| number);
            let part = number.zip(last.map(|last| last.record));
            part.ok_or_else(|| invalid(&stored.key, "it has no part"))
        };
        let all = key::parts(upload);
        self.walk_page((&all, &key::after(&all)), start, limit, read).await
    }

    pub(crate) async fn chunk_walk(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<WalkPage<(ChunkOwner, Vec<Chunk>)>, Error> {
        if let Some(start) = start.and_then(|start| start.strip_prefix(VALUES)) {
            return self.value_chunk_walk(start, limit).await;
        }
        let read = |stored: &StoredRecord| {
            let chunks = if stored.key.starts_with(key::PARTS) {
                let versions = decode_part(&stored.key, &stored.value)?.versions;
                versions.into_iter().flat_map(|version| version.record.part.chunks).collect()
            } else {
                match decode_object(&stored.key, &stored.value)?.contents {
                    Contents::Chunks(chunks) => chunks,
                    Contents::Parts { .. } => Vec::new(),
                }
            };
            Ok((stored.key.parse()?, chunks))
        };
        let all =
            if start.is_some_and(|start| start.starts_with(key::PARTS)) { key::PARTS } else { key::OBJECTS };
        let mut page = self.walk_page((all, &key::after(all)), start, limit, read).await?;
        if page.next.is_none() {
            page.next = Some(if all == key::OBJECTS { key::PARTS } else { VALUES }.to_owned());
        }
        Ok(page)
    }

    /// Goes on with the values of users. `start` is the id of a namespace and a key in it, or empty.
    async fn value_chunk_walk(
        &self,
        start: &str,
        limit: usize,
    ) -> Result<WalkPage<(ChunkOwner, Vec<Chunk>)>, Error> {
        let mut namespaces = self.value_namespaces().await?;
        namespaces.sort_unstable();
        let (from, key) = match start.split_once(':') {
            Some((id, key)) => {
                let id = id.parse::<Uuid>().map_err(|error| invalid(start, error.to_string()))?;
                (Some(id), Some(key))
            }
            None => (None, None),
        };
        // One that is gone meanwhile is left out
        let mut left = namespaces.into_iter().filter(|id| from.is_none_or(|from| *id >= from));
        let Some(namespace) = left.next() else {
            return Ok(WalkPage { found: Vec::new(), damaged: Vec::new(), next: None });
        };
        let key = key.filter(|_| from == Some(namespace));
        let page = self.value_walk(namespace, key, limit).await?;
        let next = match page.next {
            Some(key) => Some(format!("{VALUES}{namespace}:{key}")),
            None => left.next().map(|id| format!("{VALUES}{id}:")),
        };
        let found = page.found.into_iter().map(|piece| (piece.owner, piece.chunks)).collect();
        Ok(WalkPage { found, damaged: page.damaged, next })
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
