use ouroblob_catalog::Catalog;
use ouroblob_catalog::NewUpload;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_types::Uuid;

use crate::Client;
use crate::Condition;
use crate::Error;
use crate::Object;
use crate::Part;
use crate::Upload;
use crate::UploadEntry;
use crate::UploadOptions;
use crate::object::time;

/// Uploads of objects in parts.
impl<C: Catalog, K: Cluster> Client<C, K> {
    /// Starts an upload of an object in parts.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, the name is not allowed, or the catalog fails.
    pub async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: UploadOptions,
    ) -> Result<Upload, Error> {
        let UploadOptions { headers, metadata } = options;
        let id = self.catalog.upload_create(bucket, name, NewUpload { headers, metadata }).await?;
        Ok(Upload { bucket: bucket.to_owned(), name: name.to_owned(), id })
    }

    /// Returns the parts with these numbers and etags, to complete the upload with them.
    /// It also works when the object was already made from the same parts.
    ///
    /// # Errors
    ///
    /// When there is no such upload and no such object, a part isn't there with its etag,
    /// or the catalog fails.
    pub async fn upload_parts(&self, upload: &Upload, parts: &[(u32, String)]) -> Result<Vec<Part>, Error> {
        let Upload { bucket, name, id } = upload;
        let found = self.catalog.upload_parts(bucket, name, *id, parts).await?;
        Ok(parts.iter().zip(found).map(|((number, _), record)| Part::new(*number, record)).collect())
    }

    /// Makes an object from the parts with these numbers and etags, and ends the
    /// upload. `etag` and `checksum` are those of the object.
    ///
    /// # Errors
    ///
    /// When there is no such upload, a part isn't there with its etag, they aren't in
    /// order, the condition isn't met, or the catalog fails. The upload stays then,
    /// but if the store of the catalog fails, it is not known whether the object exists.
    pub async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[(u32, String)],
        etag: impl Into<String>,
        checksum: Option<String>,
        condition: Option<&Condition>,
    ) -> Result<Object, Error> {
        let Upload { bucket, name, id } = upload;
        let (etag, condition) = (etag.into(), Condition::of(condition));
        self.catalog.upload_complete(bucket, name, *id, parts, etag, checksum, condition).await?;
        // If somebody has replaced it already, that is what is there now
        let object = self.catalog.object_get(bucket, name, Read::Cached).await?;
        Ok(object.ok_or(Error::Gone)?.into())
    }

    /// Ends an upload, and deletes its parts.
    ///
    /// # Errors
    ///
    /// When there is no such upload, or the catalog fails.
    pub async fn upload_abort(&self, upload: &Upload) -> Result<(), Error> {
        Ok(self.catalog.upload_abort(&upload.bucket, &upload.name, upload.id).await?)
    }

    /// Lists up to `limit` uploads of the names that start with `prefix`, after the one
    /// with the name and the id `start_after`, or without an id after all of that name. The
    /// order is always the same, but where one name starts with another, it isn't that of
    /// the names.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, or the catalog fails.
    pub async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<(&str, Option<Uuid>)>,
        limit: usize,
    ) -> Result<Vec<UploadEntry>, Error> {
        let uploads = self.catalog.upload_list(bucket, prefix, start_after, limit).await?;
        if uploads.is_empty() {
            self.bucket_find(bucket, Read::Fresh).await?;
        }
        let entry = |found: ouroblob_catalog::Upload| UploadEntry {
            upload: Upload { bucket: bucket.to_owned(), name: found.name, id: found.id },
            created: time(found.record.created_ms),
        };
        Ok(uploads.into_iter().map(entry).collect())
    }

    /// Lists up to `limit` parts of an upload, in the order of their numbers, after the
    /// number `start_after`.
    ///
    /// # Errors
    ///
    /// When there is no such upload, or the catalog fails.
    pub async fn part_list(
        &self,
        upload: &Upload,
        start_after: u32,
        limit: usize,
    ) -> Result<Vec<Part>, Error> {
        let Upload { bucket, name, id } = upload;
        let parts = self.catalog.part_list(bucket, name, *id, start_after, limit).await?;
        Ok(parts.into_iter().map(|(number, record)| Part::new(number, record)).collect())
    }
}
