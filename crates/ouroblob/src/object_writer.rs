use std::time::SystemTime;

use bytes::Bytes;
use ouroblob_catalog::BucketRecord;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::NewPart;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;

use crate::chunk_writer::ChunkWriter;
use crate::chunk_writer::LateOwner;
use crate::chunk_writer::Written;
use crate::objects::Client;
use crate::objects::Condition;
use crate::objects::Error;
use crate::objects::Object;
use crate::objects::Part;
use crate::objects::Upload;
use crate::objects::WriterOptions;

/// Writes an object, which exists only once this is closed. If it is dropped before,
/// nothing is left.
#[derive(Debug)]
#[must_use = "the object exists only once it is closed"]
pub struct ObjectWriter<C, K> {
    client: Client<C, K>,
    bucket: String,
    name: String,
    options: WriterOptions,
    chunks: ChunkWriter<K>,
    owner: ChunkOwner,
}

impl<C: Catalog, K: Cluster + 'static> Client<C, K> {
    /// Starts to write an object.
    ///
    /// # Errors
    ///
    /// When there is no such bucket, the name is not allowed, or the catalog fails.
    pub async fn object_writer(
        &self,
        bucket: &str,
        name: &str,
        options: WriterOptions,
    ) -> Result<ObjectWriter<C, K>, Error> {
        let record = self.bucket_record(bucket).await?;
        let owner = ChunkOwner::object(record.id, name)?;
        let chunks = ChunkWriter::new(self.nodes.clone(), self.buffers.clone(), record.replicas, &owner);
        Ok(ObjectWriter {
            client: self.clone(),
            bucket: bucket.to_owned(),
            name: name.to_owned(),
            options,
            chunks,
            owner,
        })
    }

    /// Returns what is known of a bucket.
    pub(crate) async fn bucket_record(&self, bucket: &str) -> Result<BucketRecord, Error> {
        match self.catalog.bucket_get(bucket, Read::Cached).await? {
            Some(record) => Ok(record),
            // It may have been created just now
            None => self.bucket_find(bucket, Read::Fresh).await,
        }
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> ObjectWriter<C, K> {
    /// Adds data to the end. Waits while too much of it is not stored yet.
    ///
    /// # Errors
    ///
    /// When too few nodes can store it. The object can't be written any more then, nor
    /// if this is dropped before it is done.
    pub async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.chunks.write(data).await
    }

    /// Makes the object exist, once all its data is stored.
    ///
    /// # Errors
    ///
    /// When too few nodes can store the data, the condition isn't met, the bucket is
    /// gone, or the catalog fails. If the store of the catalog fails, it is not known
    /// whether the object exists.
    /// [`Error::BucketReplaced`] when the bucket was deleted and created again.
    pub async fn close(self, etag: impl Into<String>, checksum: Option<String>) -> Result<Object, Error> {
        let Self { client, bucket, name, options, chunks, owner } = self;
        let started = Some(chunks.started());
        let Written { size, chunks, late } = chunks.finish().await?;
        let WriterOptions { headers, metadata, tags, condition } = options;
        // Without chunks, it doesn't matter for which bucket they were written
        let for_owner = (!chunks.is_empty()).then(|| owner.clone());
        let etag = etag.into();
        let object =
            NewObject { size, etag, checksum, headers, metadata, tags, chunks, owner: for_owner, started };
        let created = SystemTime::now();
        let condition = Condition::of(condition.as_ref());
        match client.catalog.object_commit(&bucket, &name, object.clone(), condition).await {
            // This process may have remembered the old bucket when it began
            Err(CatalogError::NoSuchBucket { .. })
                if client.catalog.bucket_get(&bucket, Read::Fresh).await?.is_some() =>
            {
                return Err(Error::BucketReplaced { bucket });
            }
            result => result?,
        };
        client.add_late(LateOwner::Record(owner), late).await;
        let NewObject { size, etag, checksum, headers, metadata, tags, .. } = object;
        Ok(Object { size, etag, checksum, created, headers, metadata, tags, parts: Vec::new() })
    }
}

/// Writes a part of an upload, which exists only once this is closed. If it is dropped
/// before, nothing is left.
#[derive(Debug)]
#[must_use = "the part exists only once it is closed"]
pub struct PartWriter<C, K> {
    client: Client<C, K>,
    upload: Upload,
    number: u32,
    chunks: ChunkWriter<K>,
}

impl<C: Catalog, K: Cluster + 'static> Client<C, K> {
    /// Starts to write a part, which will replace the one with the same number.
    ///
    /// # Errors
    ///
    /// When there is no such upload, the number is not from 1 to 10000, or the catalog
    /// fails.
    pub async fn upload_writer(&self, upload: &Upload, part: u32) -> Result<PartWriter<C, K>, Error> {
        let owner = ChunkOwner::part(upload.id, part)?;
        if self.catalog.upload_get(&upload.bucket, &upload.name, upload.id).await?.is_none() {
            return Err(ouroblob_catalog::Error::NoSuchUpload { upload: upload.id }.into());
        }
        let replicas = self.bucket_record(&upload.bucket).await?.replicas;
        let chunks = ChunkWriter::new(self.nodes.clone(), self.buffers.clone(), replicas, &owner);
        Ok(PartWriter { client: self.clone(), upload: upload.clone(), number: part, chunks })
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> PartWriter<C, K> {
    /// Adds data to the end. Waits while too much of it is not stored yet.
    ///
    /// # Errors
    ///
    /// When too few nodes can store it. The part can't be written any more then, nor if
    /// this is dropped before it is done.
    pub async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.chunks.write(data).await
    }

    /// Makes the part exist, once all its data is stored.
    ///
    /// # Errors
    ///
    /// When too few nodes can store the data, the upload is gone, or the catalog fails.
    pub async fn close(self, etag: impl Into<String>, checksum: Option<String>) -> Result<Part, Error> {
        let Self { client, upload, number, chunks } = self;
        let Upload { bucket, name, id } = &upload;
        let started = Some(chunks.started());
        let Written { size, chunks, late } = chunks.finish().await?;
        let part = NewPart { size, etag: etag.into(), checksum, chunks, started };
        let created = SystemTime::now();
        client.catalog.part_commit(bucket, name, *id, number, part.clone()).await?;
        client.add_late(LateOwner::Record(ChunkOwner::part(*id, number)?), late).await;
        let NewPart { size, etag, checksum, .. } = part;
        Ok(Part { number, size, etag, checksum, created })
    }
}
