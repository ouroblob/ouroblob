use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_sdk::Client;
use ouroblob_sdk::ReaderOptions;
use ouroblob_sdk::UploadOptions;

use crate::Bucket;
use crate::Condition;
use crate::Object;
use crate::ObjectList;
use crate::ObjectReader;
use crate::Part;
use crate::PartId;
use crate::PartList;
use crate::Range;
use crate::Store;
use crate::StoreError;
use crate::Upload;
use crate::UploadList;
use crate::Writer;
use crate::WriterOptions;
use crate::sdk_object::sdk_condition;
use crate::sdk_object::sdk_range;
use crate::sdk_object::sdk_upload;

/// Stores the objects on the nodes of ouroblob.
impl<C: Catalog + 'static, K: Cluster + 'static> Store for Client<C, K> {
    type ObjectWriter = ouroblob_sdk::ObjectWriter<C, K>;
    type ObjectReader = SdkObjectReader<C, K>;
    type PartWriter = ouroblob_sdk::PartWriter<C, K>;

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

    async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<Self::ObjectWriter, StoreError> {
        let WriterOptions { headers, metadata, condition } = options;
        let condition = condition.map(sdk_condition);
        let options = ouroblob_sdk::WriterOptions { headers, metadata, condition };
        Ok(self.object_writer(bucket, name, options).await?)
    }

    async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<Self::ObjectReader, StoreError> {
        let options = ReaderOptions { range: range.map(sdk_range) };
        let reader = self.object_reader(bucket, name, options).await?;
        Ok(SdkObjectReader { object: reader.object().clone().into(), reader })
    }

    async fn object_head(&self, bucket: &str, name: &str) -> Result<Object, StoreError> {
        Ok(self.object_head(bucket, name).await?.into())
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

    async fn upload_create(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<String, StoreError> {
        let WriterOptions { headers, metadata, .. } = options;
        Ok(self.upload_create(bucket, name, UploadOptions { headers, metadata }).await?.id.to_string())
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
        Ok(self.upload_complete(&upload, &parts, etag, checksum, condition.as_ref()).await?.into())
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
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for ouroblob_sdk::ObjectWriter<C, K> {
    type Written = Object;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        Ok(self.write(data).await?)
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Object, StoreError> {
        Ok(self.close(etag, checksum).await?.into())
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for ouroblob_sdk::PartWriter<C, K> {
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
    reader: ouroblob_sdk::ObjectReader<C, K>,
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

#[cfg(test)]
#[path = "tests/sdk_store.rs"]
mod tests;
