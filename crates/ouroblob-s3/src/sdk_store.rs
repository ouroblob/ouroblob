//! How the SDK says what the gateway knows of buckets and objects.

use std::collections::BTreeMap;

use bytes::Bytes;
use ouroblob::objects::BucketChange;
use ouroblob::objects::ByteRange;
use ouroblob::objects::CatalogError;
use ouroblob::objects::Client;
use ouroblob::objects::Error;
use ouroblob::objects::MetaError;
use ouroblob::objects::PartRef;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectEntry;
use crate::ObjectList;
use crate::ObjectPart;
use crate::ObjectReader;
use crate::Part;
use crate::PartId;
use crate::PartList;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadEntry;
use crate::UploadList;
use crate::Writer;
use crate::WriterOptions;

/// Stores the objects on the nodes of ouroblob.
impl<C: Catalog + 'static, K: Cluster + 'static> Store for Client<C, K> {
    type ObjectWriter = ouroblob::objects::ObjectWriter<C, K>;
    type ObjectReader = SdkObjectReader<C, K>;
    type PartWriter = ouroblob::objects::PartWriter<C, K>;

    async fn bucket_create(&self, bucket: &str) -> Result<(), StoreError> {
        self.bucket_create(bucket).await?;
        Ok(())
    }

    async fn bucket_get(&self, bucket: &str) -> Result<Bucket, StoreError> {
        Ok(self.bucket_get(bucket).await?.into())
    }

    async fn bucket_list(&self) -> Result<Vec<Bucket>, StoreError> {
        Ok(self.bucket_list().await?.into_iter().map(Bucket::from).collect())
    }

    async fn bucket_delete(&self, bucket: &str) -> Result<(), StoreError> {
        Ok(self.bucket_delete(bucket).await?)
    }

    async fn bucket_configure(&self, bucket: &str, change: BucketChange) -> Result<(), StoreError> {
        Ok(self.bucket_configure(bucket, change).await?)
    }

    async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<Self::ObjectWriter, StoreError> {
        let WriterOptions { headers, metadata, tags, condition } = options;
        let condition = condition.map(sdk_condition);
        let options = ouroblob::objects::WriterOptions { headers, metadata, tags, condition };
        Ok(self.object_writer(bucket, name, options).await?)
    }

    async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<Self::ObjectReader, StoreError> {
        let options = ReaderOptions {
            range: range.map(|range| match range {
                Range::From(first) => ByteRange::From(first),
                Range::Between(first, last) => ByteRange::Within(first..last.saturating_add(1)),
                Range::Last(length) => ByteRange::Last(length),
            }),
        };
        let reader = self.object_reader(bucket, name, options).await?;
        Ok(SdkObjectReader { object: reader.object().clone().into(), reader })
    }

    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError> {
        Ok(self.object_head(bucket, name).await?.into())
    }

    async fn object_refresh(&self, bucket: &str, name: &str) -> Result<(), StoreError> {
        Ok(self.object_refresh(bucket, name).await?)
    }

    async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        start_after: Option<&str>,
        limit: usize,
    ) -> Result<ObjectList, StoreError> {
        let (delimiter, start_after) = (delimiter.unwrap_or_default(), start_after.unwrap_or_default());
        Ok(self.object_list(bucket, prefix, delimiter, start_after, limit).await?.into())
    }

    async fn object_delete(&self, bucket: &str, name: &str, etag: Option<&str>) -> Result<(), StoreError> {
        Ok(self.object_delete(bucket, name, etag).await?)
    }

    async fn object_tag(
        &self,
        bucket: &str,
        name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(), StoreError> {
        Ok(self.object_tag(bucket, name, tags).await?)
    }

    async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<String, StoreError> {
        let WriterOptions { headers, metadata, tags, .. } = options;
        Ok(self.upload_create(bucket, name, UploadOptions { headers, metadata, tags }).await?.id.to_string())
    }

    async fn upload_writer(&self, upload: &Upload, part: u32) -> Result<Self::PartWriter, StoreError> {
        Ok(self.upload_writer(&sdk_upload(upload)?, part).await?)
    }

    async fn upload_parts(&self, upload: &Upload, parts: &[PartId]) -> Result<Vec<Part>, StoreError> {
        let parts = self.upload_parts(&sdk_upload(upload)?, &numbers_and_etags(parts)).await?;
        Ok(parts.into_iter().map(Part::from).collect())
    }

    async fn upload_complete(
        &self,
        upload: &Upload,
        parts: &[PartId],
        etag: String,
        checksum: Option<String>,
        condition: Option<Condition>,
    ) -> Result<Object, StoreError> {
        let parts = numbers_and_etags(parts);
        let condition = condition.map(sdk_condition);
        let upload = sdk_upload(upload)?;
        match self.upload_complete(&upload, &parts, etag, checksum, condition.as_ref()).await {
            Ok(object) => Ok(object.into()),
            // The object was made, by this request or another one, and somebody has deleted it since
            Err(Error::Gone) => Err(StoreError::NoUpload),
            Err(error) => Err(error.into()),
        }
    }

    async fn upload_abort(&self, upload: &Upload) -> Result<(), StoreError> {
        Ok(self.upload_abort(&sdk_upload(upload)?).await?)
    }

    async fn upload_list(
        &self,
        bucket: &str,
        prefix: &str,
        after: Option<(&str, Option<&str>)>,
        limit: usize,
    ) -> Result<UploadList, StoreError> {
        // With a wrong id, all uploads of that name count as listed
        let after = after.map(|(name, id)| (name, id.and_then(|id| id.parse().ok())));
        let mut uploads = self.upload_list(bucket, prefix, after, limit.saturating_add(1)).await?;
        let more = uploads.len() > limit;
        uploads.truncate(limit);
        Ok(UploadList { uploads: uploads.into_iter().map(Into::into).collect(), more })
    }

    async fn part_list(&self, upload: &Upload, after: u32, limit: usize) -> Result<PartList, StoreError> {
        let mut parts = self.part_list(&sdk_upload(upload)?, after, limit.saturating_add(1)).await?;
        let more = parts.len() > limit;
        parts.truncate(limit);
        Ok(PartList { parts: parts.into_iter().map(Part::from).collect(), more })
    }

    async fn until_settled(&self) {
        self.until_copied().await;
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for ouroblob::objects::ObjectWriter<C, K> {
    type Written = Object;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        Ok(self.write(data).await?)
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Object, StoreError> {
        Ok(self.close(etag, checksum).await?.into())
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for ouroblob::objects::PartWriter<C, K> {
    type Written = Part;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        Ok(self.write(data).await?)
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Part, StoreError> {
        Ok(self.close(etag, checksum).await?.into())
    }
}

/// Reads an object from the nodes of ouroblob.
#[derive(Debug)]
pub struct SdkObjectReader<C, K> {
    reader: ouroblob::objects::ObjectReader<C, K>,
    object: Object,
}

impl<C: Catalog + 'static, K: Cluster + 'static> ObjectReader for SdkObjectReader<C, K> {
    fn object(&self) -> &Object {
        &self.object
    }

    async fn read(&mut self) -> Result<Option<Bytes>, StoreError> {
        Ok(self.reader.read().await?)
    }
}

fn numbers_and_etags(parts: &[PartId]) -> Vec<(u32, String)> {
    parts.iter().map(|part| (part.number, part.etag.clone())).collect()
}

impl From<ouroblob::objects::Bucket> for Bucket {
    fn from(bucket: ouroblob::objects::Bucket) -> Self {
        let ouroblob::objects::Bucket { name, created, cors, expiry, .. } = bucket;
        Self { name, created, cors, expiry }
    }
}

impl From<ouroblob::objects::Object> for Object {
    fn from(object: ouroblob::objects::Object) -> Self {
        let ouroblob::objects::Object { size, etag, checksum, created, headers, metadata, tags, parts } =
            object;
        let parts = parts.into_iter().map(ObjectPart::from).collect();
        Self { size, etag, checksum, modified: created, headers, metadata, tags, parts }
    }
}

impl From<PartRef> for ObjectPart {
    fn from(part: PartRef) -> Self {
        let PartRef { number, size, checksum, .. } = part;
        Self { number, size, checksum }
    }
}

impl From<ouroblob::objects::Part> for Part {
    fn from(part: ouroblob::objects::Part) -> Self {
        let ouroblob::objects::Part { number, size, etag, checksum, created } = part;
        Self { number, size, etag, checksum, modified: created }
    }
}

impl From<ouroblob::objects::ObjectList> for ObjectList {
    fn from(list: ouroblob::objects::ObjectList) -> Self {
        let entry = |(name, object): (String, ouroblob::objects::Object)| ObjectEntry {
            name,
            size: object.size,
            etag: object.etag,
            modified: object.created,
        };
        let objects = list.objects.into_iter().map(entry).collect();
        Self { objects, prefixes: list.prefixes, next: list.next }
    }
}

impl From<ouroblob::objects::UploadEntry> for UploadEntry {
    fn from(entry: ouroblob::objects::UploadEntry) -> Self {
        Self { name: entry.upload.name, id: entry.upload.id.to_string(), created: entry.created }
    }
}

/// Finds an upload that the client has named. One whose id is none was never there.
fn sdk_upload(upload: &Upload) -> Result<ouroblob::objects::Upload, StoreError> {
    let Upload { bucket, name, id } = upload.clone();
    Ok(ouroblob::objects::Upload { bucket, name, id: id.parse().map_err(|_| StoreError::NoUpload)? })
}

fn sdk_condition(condition: Condition) -> ouroblob::objects::Condition {
    match condition {
        Condition::Absent => ouroblob::objects::Condition::IfNotExists,
        Condition::Etag(etag) => ouroblob::objects::Condition::IfMatch(etag),
    }
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        match error {
            Error::NoSuchObject { .. } => Self::NoObject,
            Error::OutsideRange { .. } => Self::OutsideRange,
            Error::Catalog(error) => match error {
                CatalogError::NoSuchBucket { .. } => Self::NoBucket,
                CatalogError::BucketExists { .. } => Self::BucketExists,
                CatalogError::BucketNotEmpty { .. } => Self::BucketNotEmpty,
                // Only an etag can't be that of nothing
                CatalogError::ConditionFailed { found: None } => Self::NoObject,
                CatalogError::ConditionFailed { .. } => Self::ConditionFailed,
                CatalogError::Conflict => Self::Conflict,
                CatalogError::Busy => Self::Busy,
                CatalogError::NoSuchUpload { .. } => Self::NoUpload,
                CatalogError::InvalidPart { .. } => Self::NoPart,
                CatalogError::NotUpgraded => Self::NotUpgraded,
                CatalogError::Meta(MetaError::Unreachable(_)) => Self::Unavailable(error.into()),
                _ => Self::Other(error.into()),
            },
            Error::Busy => Self::Overloaded,
            Error::Full => Self::Full,
            Error::Cluster(_)
            | Error::NotStored { .. }
            | Error::Unreadable { .. }
            | Error::Archive(_)
            | Error::BucketReplaced { .. } => Self::Unavailable(error.into()),
            _ => Self::Other(error.into()),
        }
    }
}

#[cfg(test)]
#[path = "tests/sdk_store.rs"]
mod tests;
