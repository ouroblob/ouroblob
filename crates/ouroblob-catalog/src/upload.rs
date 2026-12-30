//! What is done with uploads.
//!
//! Completing one takes several records. Its parts are sealed first, so that none
//! of them can change any more. Then the record of the upload says that an object is
//! being made from it, and from then on nobody else can add a part or abort it. Then
//! the object is written, and at last the upload is deleted. If the process stops in
//! between, completing it again goes on from there.

use std::time::Instant;

use futures_util::future::join_all;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Condition;
use crate::Contents;
use crate::Error;
use crate::NewUpload;
use crate::ObjectRecord;
use crate::PartRef;
use crate::RecordCatalog;
use crate::Upload;
use crate::UploadRecord;
use crate::encoding::Completing;
use crate::encoding::StartedUpload;
use crate::encoding::decode_upload;
use crate::encoding::encode_upload;
use crate::key;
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
        let key = key::upload(&key::object(bucket, name)?, id);
        self.bucket_check(bucket).await?;
        let record = UploadRecord { created_ms: now_ms(), upload };
        // If it is there, then it is from our own write, whose reply was lost
        self.store.record_put(&key, encode_upload(&StartedUpload { record, completing: None }), None).await?;
        if self.bucket_hold(bucket).await? {
            return Ok(id);
        }
        self.record_remove(&key).await?;
        Err(Error::NoSuchBucket { bucket: bucket.to_owned() })
    }

    pub(crate) async fn upload_get(
        &self,
        bucket: &str,
        name: &str,
        upload: Uuid,
    ) -> Result<Option<UploadRecord>, Error> {
        let found = self.upload_find(&key::object(bucket, name)?, upload).await?;
        Ok(found.filter(|(found, _)| found.completing.is_none()).map(|(found, _)| found.record))
    }

    pub(crate) async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Uuid)>,
        limit: usize,
    ) -> Result<Vec<Upload>, Error> {
        let mut pages = self.pages(&(key::uploads(bucket)? + &key::encode_name(prefix)));
        if let Some((name, id)) = start_after {
            pages.skip_to(key::upload(&key::object(bucket, name)?, id) + "\0");
        }
        let mut uploads = Vec::new();
        while uploads.len() < limit
            && let Some(page) = pages.next().await?
        {
            for StoredRecord { key, value, .. } in &page {
                let found = decode_upload(key, value)?;
                if let Some((name, id)) = key::parse_upload(bucket, key)
                    // The prefix may also match the `:` and the id
                    && name.starts_with(prefix)
                    && found.completing.is_none()
                {
                    uploads.push(Upload { name, id, record: found.record });
                }
            }
        }
        uploads.truncate(limit);
        Ok(uploads)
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
        let key = key::object(bucket, name)?;
        if parts.is_empty() || !parts.is_sorted_by(|(a, _), (b, _)| a < b) {
            return Err(Error::InvalidPartOrder);
        }
        match self.upload_make(bucket, &key, upload, parts, etag, checksum, condition).await {
            Err(Error::NoSuchUpload { .. }) if self.object_is_from(&key, upload).await? => Ok(None),
            result => result,
        }
    }

    /// Makes an object from an upload that is still there.
    #[allow(clippy::too_many_arguments, reason = "each of them is something else")]
    async fn upload_make(
        &self,
        bucket: &str,
        key: &str,
        upload: Uuid,
        parts: &[(u32, String)],
        etag: String,
        checksum: Option<String>,
        condition: Condition<'_>,
    ) -> Result<Option<ObjectRecord>, Error> {
        let end = Instant::now() + self.patience;
        let parts = self.upload_seal(key, upload, parts).await?;
        let completing = Completing { object: Uuid::new_v4(), since_ms: now_ms() };
        let (NewUpload { headers, metadata }, was_open) = self.upload_mark(key, upload, completing).await?;
        let object = ObjectRecord {
            id: completing.object,
            created_ms: completing.since_ms,
            size: parts.iter().map(|part| part.size).sum(),
            etag,
            checksum,
            headers,
            metadata,
            contents: Contents::Parts { upload, parts },
        };
        let replaced = match self.object_place(bucket, key, &object, condition, end).await {
            Ok(Placed::There(version, replaced)) => {
                // Only after writing the object: if the upload is gone, then another
                // object from it was there and may be deleted already, with its parts
                if self.upload_find(key, upload).await?.is_none()
                    && self.store.record_delete(key, version).await?
                {
                    return Err(Error::NoSuchUpload { upload });
                }
                replaced
            }
            Ok(Placed::Overtaken) => None,
            // Whoever has made it does the rest
            Ok(Placed::AlreadyMade) => return Ok(None),
            Err(error) => {
                if was_open && matches!(error, Error::ConditionFailed { .. }) {
                    self.upload_unmark(key, upload, completing).await?;
                }
                return Err(error);
            }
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
        if self.upload_find(object, upload).await?.is_none() {
            return Err(Error::NoSuchUpload { upload });
        }
        sealed.into_iter().collect()
    }

    /// Returns whether the object with this key was made from this upload.
    async fn object_is_from(&self, key: &str, upload: Uuid) -> Result<bool, Error> {
        let found = self.object_find(key).await?;
        Ok(found.is_some_and(|found| found.object.upload() == Some(upload)))
    }

    pub(crate) async fn upload_abort(&self, bucket: &str, name: &str, upload: Uuid) -> Result<(), Error> {
        let object = key::object(bucket, name)?;
        let (_, stored) = self.upload_find_open(&object, upload).await?;
        if !self.store.record_delete(&stored.key, stored.version).await? {
            // Somebody completes, has completed or has aborted it, or it was our own
            // delete and its reply was lost. The last two are the same.
            if self.upload_find(&object, upload).await?.is_some()
                || self.object_is_from(&object, upload).await?
            {
                return Err(Error::NoSuchUpload { upload });
            }
        }
        self.upload_clean(&object, upload).await
    }

    /// Returns an upload that is there, and that nobody completes.
    pub(crate) async fn upload_find_open(
        &self,
        object: &str,
        upload: Uuid,
    ) -> Result<(StartedUpload, StoredRecord), Error> {
        let found = self.upload_find(object, upload).await?;
        found.filter(|(found, _)| found.completing.is_none()).ok_or(Error::NoSuchUpload { upload })
    }

    /// Returns an upload of the object with this key, also if somebody completes it.
    pub(crate) async fn upload_find(
        &self,
        object: &str,
        upload: Uuid,
    ) -> Result<Option<(StartedUpload, StoredRecord)>, Error> {
        let key = key::upload(object, upload);
        let stored = self.store.record_get(&key).await?;
        stored.map(|stored| Ok((decode_upload(&key, &stored.value)?, stored))).transpose()
    }

    /// Says that an object is being made from an upload, also if somebody else has
    /// said so. Returns what the object gets, and whether nobody had.
    async fn upload_mark(
        &self,
        object: &str,
        upload: Uuid,
        completing: Completing,
    ) -> Result<(NewUpload, bool), Error> {
        let mut was_open = true;
        loop {
            let found = self.upload_find(object, upload).await?;
            let (mut found, stored) = found.ok_or(Error::NoSuchUpload { upload })?;
            if found.completing == Some(completing) {
                return Ok((found.record.upload, was_open));
            }
            was_open = found.completing.is_none();
            found.completing = Some(completing);
            // Read it again, whoever has written it
            self.store.record_put(&stored.key, encode_upload(&found), Some(stored.version)).await?;
        }
    }

    /// Says that no object is being made from an upload any more, unless somebody
    /// else makes one now. One that has taken over from another can't say that, as
    /// the other may go on.
    async fn upload_unmark(&self, object: &str, upload: Uuid, completing: Completing) -> Result<(), Error> {
        while let Some((mut found, stored)) = self.upload_find(object, upload).await?
            && found.completing == Some(completing)
        {
            found.completing = None;
            self.store.record_put(&stored.key, encode_upload(&found), Some(stored.version)).await?;
        }
        Ok(())
    }
}
