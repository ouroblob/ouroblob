//! What is done with uploads.
//!
//! Completing one takes several records. Its parts are sealed first, so that none
//! of them can change any more. Then the record of the upload says that an object is
//! being made from it. Then
//! the object is written, and at last the upload is deleted. If the process stops in
//! between, completing it again goes on from there. The record of the upload also says
//! what object was there at first, so that a later try never replaces a newer one.
//!
//! If it is aborted after somebody has begun to complete it, its record says so and
//! stays with the parts. Nobody begins to write the object then, but if it is written at
//! that very moment, it is there and has all its parts.

use std::time::Instant;

use futures_util::future::join_all;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::Condition;
use crate::Contents;
use crate::Error;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::PartRecord;
use crate::PartRef;
use crate::Read;
use crate::RecordCatalog;
use crate::Upload;
use crate::UploadRecord;
use crate::bucket::BucketRef;
use crate::encoding::Completing;
use crate::encoding::StartedUpload;
use crate::encoding::TAGS_FORMAT;
use crate::encoding::decode_upload;
use crate::encoding::encode_upload;
use crate::key;
use crate::object::FirstTry;
use crate::object::Placed;
use crate::record_catalog::PAGE;

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        upload: NewUpload,
    ) -> Result<Uuid, Error> {
        let id = Uuid::new_v4();
        key::check_name(name)?;
        if !upload.tags.is_empty() && self.store.config_get(CLUSTER_FORMAT).await? < TAGS_FORMAT {
            return Err(Error::NotUpgraded);
        }
        let record = UploadRecord { created_ms: now_ms(), upload };
        let value =
            encode_upload(&StartedUpload { record, completing: None, aborted_ms: None, going: None }, &[]);
        let end = Instant::now() + self.patience;
        let create = async |bucket: BucketRef<'_>| self.upload_create_in(bucket, name, id, &value).await;
        self.bucket_write(bucket, end, create).await?;
        Ok(id)
    }

    async fn upload_create_in(
        &self,
        bucket: BucketRef<'_>,
        name: &str,
        id: Uuid,
        value: &[u8],
    ) -> Result<(), Error> {
        let key = key::upload(&key::object(bucket.id, name)?, id);
        // If it is there, then it is from our own write, whose reply was lost
        self.store.record_put(&key, value.to_vec(), None).await?;
        if self.bucket_hold(bucket).await? {
            return Ok(());
        }
        self.record_remove(&key).await?;
        Err(Error::NoSuchBucket { bucket: bucket.name.to_owned() })
    }

    pub(crate) async fn upload_get(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
    ) -> Result<Option<UploadRecord>, Error> {
        match self.upload_show(bucket, name, upload).await {
            Ok((_, record)) => Ok(Some(record)),
            Err(Error::NoSuchUpload { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<Upload>, Error> {
        let list = async |bucket: BucketRef<'_>| {
            let uploads = self.upload_list_in(bucket, prefix, start_after, limit).await?;
            Ok((!uploads.is_empty()).then_some(uploads))
        };
        Ok(self.bucket_search(bucket, list).await?.unwrap_or_default())
    }

    async fn upload_list_in(
        &self,
        bucket: BucketRef<'_>,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<Upload>, Error> {
        let mut pages = self.pages(&(key::uploads(bucket.id) + &key::encode_name(prefix)));
        let mut left_out = None;
        if let Some((name, id)) = start_after {
            let object = key::object(bucket.id, name)?;
            pages.skip_to(match id {
                Some(id) => key::upload(&object, id) + "\0",
                // Longer names come before its own uploads if they go on with less than a `:`
                None => {
                    left_out = Some(name);
                    key::uploads(bucket.id) + &key::encode_name(name)
                }
            });
        }
        let mut uploads = Vec::new();
        while uploads.len() < limit
            && let Some(page) = pages.next().await?
        {
            for StoredRecord { key, value, .. } in &page {
                let found = decode_upload(key, value)?;
                if let Some((name, id)) = key::parse_upload(bucket.id, key)
                    // The prefix may also match the `:` and the id
                    && name.starts_with(prefix)
                    && Some(name.as_str()) != left_out
                    && self.upload_is_going(&key::object(bucket.id, &name)?, id, &found).await?
                {
                    uploads.push(Upload { name, id, record: found.record });
                }
            }
        }
        uploads.truncate(limit);
        Ok(uploads)
    }

    pub(crate) async fn upload_parts(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
    ) -> Result<Vec<PartRecord>, Error> {
        let (_, key) = self.upload_object(bucket, name, upload).await?;
        let mut found = Vec::with_capacity(parts.len());
        for page in parts.chunks(PAGE) {
            let finds = page.iter().map(|(number, etag)| self.part_with(upload, *number, etag));
            found.extend(join_all(finds).await);
        }
        // Only after that, as the parts go away after the upload
        if self.upload_find_going(&key, upload).await?.is_none()
            && !self.object_is_of(&key, upload, parts).await?
        {
            return Err(Error::NoSuchUpload { upload });
        }
        found.into_iter().collect()
    }

    #[allow(clippy::too_many_arguments, reason = "each of them is something else")]
    pub(crate) async fn upload_complete(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        parts: &[(u32, String)],
        etag: String,
        checksum: Option<String>,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        if parts.is_empty() || !parts.is_sorted_by(|(a, _), (b, _)| a < b) {
            return Err(Error::InvalidPartOrder);
        }
        let end = Instant::now() + self.patience;
        let object = async || self.upload_object(bucket, name, upload).await;
        let (bucket, key) = self.until(end, object).await?;
        match self.upload_make(bucket, &key, upload, parts, etag, checksum, condition).await {
            Err(Error::NoSuchUpload { .. }) if self.object_is_of(&key, upload, parts).await? => Ok(None),
            result => result,
        }
    }

    /// Makes an object from an upload that is still there.
    #[allow(clippy::too_many_arguments, reason = "each of them is something else")]
    async fn upload_make(
        &self,
        bucket: BucketRef<'_>,
        key: &str,
        upload: Uuid,
        parts: &[(u32, String)],
        etag: String,
        checksum: Option<String>,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        let end = Instant::now() + self.patience;
        let parts = self.until(end, async || self.upload_seal(key, upload, parts).await).await?;
        let watch = Stopwatch::start();
        let mark = async || self.upload_mark(key, upload, condition).await;
        let (NewUpload { headers, metadata, tags }, completing) = self.until(end, mark).await?;
        let object = ObjectRecord {
            id: Uuid::new_v4(),
            created_ms: completing.since_ms,
            size: parts.iter().map(|part| part.size).sum(),
            etag,
            checksum,
            headers,
            metadata,
            tags,
            tagged: None,
            contents: Contents::Parts { upload, parts },
            replaced: Vec::new(),
        };
        let (first, time) = (Some(&FirstTry { over: completing.over }), (Some(watch), end));
        let replaced = match self.object_place(bucket, key, &object, condition, first, time).await {
            Ok(Placed::There(version, replaced)) => {
                // Only after writing the object: if the upload is gone, or has made another
                // object that goes, then that one may be deleted already, with its parts. In the
                // place of this one was nothing then
                let started = self.until(end, async || self.upload_find(key, upload).await).await?;
                let is_second =
                    started.is_none_or(|(started, _)| started.going.is_some_and(|going| going != object.id));
                if is_second && self.store.record_delete(key, version).await? {
                    return Err(Error::NoSuchUpload { upload });
                }
                replaced
            }
            Ok(Placed::Overtaken) => None,
            // Whoever has made it does the rest, or takes it back
            Ok(Placed::AlreadyMade(made)) => {
                let stays = self.until(end, async || self.object_stays(key, upload, made).await).await?;
                return if stays { Ok(None) } else { Err(Error::NoSuchUpload { upload }) };
            }
            Err(Error::Conflict) => {
                // Nobody can tell whether its object was there, so it is over
                _ = self.upload_clean(key, upload).await;
                return Err(Error::Conflict);
            }
            Err(error) => return Err(error),
        };
        // It is done all the same, and `part_clean` finds what is left
        _ = self.upload_clean(key, upload).await;
        if let Some(old) = &replaced {
            self.object_clean(key, &old.object).await;
        }
        Ok(replaced.map(|old| old.object))
    }

    /// Makes sure that the parts with these numbers and etags don't change any more.
    async fn upload_seal(
        &self,
        object: &str,
        upload: Uuid,
        parts: &[(u32, String)],
    ) -> Result<Vec<PartRef>, Error> {
        let mut sealed = Vec::with_capacity(parts.len());
        for page in parts.chunks(PAGE) {
            let seals = page.iter().map(|(number, etag)| self.part_seal(upload, *number, etag));
            sealed.extend(join_all(seals).await);
        }
        // Only after that, as the parts go away after the upload
        self.upload_check(object, upload).await?;
        sealed.into_iter().collect()
    }

    /// Returns whether the object with this key was made from this upload.
    async fn object_is_from(&self, key: &str, upload: Uuid) -> Result<bool, Error> {
        let found = self.object_find(key).await?;
        Ok(found.is_some_and(|found| found.object.upload() == Some(upload)))
    }

    /// Returns whether the object with this key was made from these parts of this upload.
    async fn object_is_of(&self, key: &str, upload: Uuid, parts: &[(u32, String)]) -> Result<bool, Error> {
        let Some(found) = self.object_find(key).await? else { return Ok(false) };
        let ids = parts.iter().map(|(number, etag)| (*number, etag.as_str()));
        Ok(found.object.upload() == Some(upload)
            && found.object.part_ids().eq(ids)
            && self.object_stays(key, upload, found.object.id).await?)
    }

    /// Returns false for an object that was made from an upload after another one from it had gone.
    /// Whoever has written it takes it back.
    async fn object_stays(&self, key: &str, upload: Uuid, object: Uuid) -> Result<bool, Error> {
        let found = self.upload_find(key, upload).await?;
        Ok(found.is_none_or(|(found, _)| found.going.is_none_or(|going| going == object)))
    }

    pub(crate) async fn upload_abort(&self, bucket: &str, name: &str, upload: Uuid) -> Result<(), Error> {
        self.upload_abort_while(bucket, name, upload, || true).await
    }

    /// Like [`Self::upload_abort`], but fails with [`Error::TooSlow`] if it may not do so any more right
    /// before it does.
    pub(crate) async fn upload_abort_while(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
        may_abort: impl Fn() -> bool,
    ) -> Result<(), Error> {
        let (_, object) = self.upload_object(bucket, name, upload).await?;
        self.upload_check(&object, upload).await?;
        while let Some((mut found, stored)) = self.upload_find(&object, upload).await?
            && found.aborted_ms.is_none()
        {
            if !may_abort() {
                return Err(Error::TooSlow);
            }
            if found.completing.is_none() {
                if self.store.record_delete(&stored.key, stored.version).await? {
                    break;
                }
                continue;
            }
            // The object may still be written, and then it needs its parts. So everything
            // stays until `part_clean`
            found.aborted_ms = Some(now_ms());
            self.store
                .record_put(&stored.key, encode_upload(&found, &stored.value), Some(stored.version))
                .await?;
        }
        if self.object_is_from(&object, upload).await? {
            return Err(Error::NoSuchUpload { upload });
        }
        if self.upload_find(&object, upload).await?.is_some() {
            return Ok(());
        }
        self.upload_clean(&object, upload).await
    }

    /// Ends the upload that an object was made from, if its record is still there. Whoever replaces
    /// or deletes the object does this first, or the upload could make it again after that. The
    /// record goes only later: if it was gone, whoever has just made the object would take it back,
    /// and with it what it has replaced.
    pub(crate) async fn upload_end(&self, key: &str, object: &ObjectRecord) -> Result<(), Error> {
        let Some(upload) = object.upload() else { return Ok(()) };
        // Somebody may complete it again at the same time
        while let Some((mut found, stored)) = self.upload_find(key, upload).await?
            && found.going.is_none()
        {
            found.aborted_ms = found.aborted_ms.or_else(|| Some(now_ms()));
            found.going = Some(object.id);
            self.store
                .record_put(&stored.key, encode_upload(&found, &stored.value), Some(stored.version))
                .await?;
        }
        Ok(())
    }

    /// Returns an upload that is neither completed nor aborted. Somebody may have begun to
    /// complete it.
    pub(crate) async fn upload_find_going(
        &self,
        object: &str,
        upload: Uuid,
    ) -> Result<Option<(StartedUpload, StoredRecord)>, Error> {
        let Some(found) = self.upload_find(object, upload).await? else { return Ok(None) };
        Ok(self.upload_is_going(object, upload, &found.0).await?.then_some(found))
    }

    /// Returns an upload that is neither completed nor aborted, for whoever only wants to
    /// see it or to add a part, with the key of the object that it is for. It may be what
    /// this process remembers, but the store is asked before it says that there is none.
    pub(crate) async fn upload_show(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
    ) -> Result<(String, UploadRecord), Error> {
        key::check_name(name)?;
        for read in [Read::Cached, Read::Fresh] {
            let Some(bucket) = self.bucket_ref(bucket, read).await? else { continue };
            let object = key::object(bucket.id, name)?;
            let key = key::upload(&object, upload);
            let Some(value) = self.read(&key, read).await? else { continue };
            let found = decode_upload(&key, &value)?;
            if self.upload_is_going(&object, upload, &found).await? {
                return Ok((object, found.record));
            }
        }
        Err(Error::NoSuchUpload { upload })
    }

    /// Returns the bucket and the key of the object that an upload is for.
    pub(crate) async fn upload_object<'a>(
        &self,
        bucket: &'a str,
        name: &str,
        upload: Uuid,
    ) -> Result<(BucketRef<'a>, String), Error> {
        key::check_name(name)?;
        let bucket = self.bucket_ref(bucket, Read::Fresh).await?.ok_or(Error::NoSuchUpload { upload })?;
        Ok((bucket, key::object(bucket.id, name)?))
    }

    /// Fails if an upload is completed or aborted.
    pub(crate) async fn upload_check(&self, object: &str, upload: Uuid) -> Result<(), Error> {
        let found = self.upload_find_going(object, upload).await?;
        found.map(|_| ()).ok_or(Error::NoSuchUpload { upload })
    }

    pub(crate) async fn upload_is_going(
        &self,
        object: &str,
        id: Uuid,
        found: &StartedUpload,
    ) -> Result<bool, Error> {
        Ok(found.aborted_ms.is_none()
            && (found.completing.is_none() || !self.object_is_from(object, id).await?))
    }

    /// Returns the record of an upload of the object with this key, whatever it says.
    pub(crate) async fn upload_find(
        &self,
        object: &str,
        upload: Uuid,
    ) -> Result<Option<(StartedUpload, StoredRecord)>, Error> {
        let key = key::upload(object, upload);
        let stored = self.store.record_get(&key).await?;
        stored.map(|stored| Ok((decode_upload(&key, &stored.value)?, stored))).transpose()
    }

    /// Says that an object is being made from an upload, if the condition is met by what
    /// is there. If somebody has said that before, only the time changes, so that nobody
    /// cleans the upload up now. But it fails if the object has changed since then.
    async fn upload_mark(
        &self,
        object: &str,
        upload: Uuid,
        condition: Condition<'_>,
    ) -> Result<(NewUpload, Completing), Error> {
        let since_ms = now_ms();
        let (mut is_marked, mut has_changed) = (false, false);
        loop {
            let found = self.upload_find(object, upload).await?;
            let found = found.filter(|(found, _)| found.aborted_ms.is_none());
            let (mut found, stored) = found.ok_or(Error::NoSuchUpload { upload })?;
            let over = match found.completing {
                // It was our own write and its reply was lost, or somebody was faster
                Some(completing) if is_marked && completing.since_ms >= since_ms => {
                    if has_changed {
                        return Err(condition.unsure());
                    }
                    return Ok((found.record.upload, completing));
                }
                Some(completing) => {
                    let current = self.object_find(object).await?.map(|current| current.object);
                    // Then an object from it was there for sure. Older versions don't say so in its record
                    if current.as_ref().is_some_and(|current| current.replaced.contains(&upload)) {
                        return Err(Error::NoSuchUpload { upload });
                    }
                    let is_made = current.as_ref().is_some_and(|current| current.upload() == Some(upload));
                    let current = current.map(|current| current.id);
                    // Nobody can tell whether an object from the last try was there. The next
                    // try begins with what is there now
                    has_changed = !is_made && current != completing.over;
                    if has_changed { current } else { completing.over }
                }
                None => {
                    let current = self.object_find(object).await?;
                    condition.check(current.as_ref())?;
                    current.map(|current| current.object.id)
                }
            };
            is_marked = true;
            found.completing = Some(Completing { over, since_ms });
            self.store
                .record_put(&stored.key, encode_upload(&found, &stored.value), Some(stored.version))
                .await?;
        }
    }
}

#[cfg(test)]
#[path = "tests/upload.rs"]
pub(crate) mod tests;
