//! What is done with uploads.

use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::StoredRecord;
use ouroblob_meta::now_ms;
use ouroblob_types::Uuid;

use crate::Error;
use crate::NewUpload;
use crate::RecordCatalog;
use crate::Upload;
use crate::UploadRecord;
use crate::encoding::StartedUpload;
use crate::encoding::decode_upload;
use crate::encoding::encode_upload;
use crate::key;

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
}
