use std::time::SystemTime;

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::NewPart;
use ouroblob_meta::Cluster;

use crate::Client;
use crate::Error;
use crate::Part;
use crate::Upload;
use crate::chunk_writer::ChunkWriter;
use crate::chunk_writer::Written;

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
        let Written { size, chunks, late } = chunks.finish().await?;
        let part = NewPart { size, etag: etag.into(), checksum, chunks };
        let created = SystemTime::now();
        client.catalog.part_commit(bucket, name, *id, number, part.clone()).await?;
        client.add_late(ChunkOwner::part(*id, number)?, late);
        let NewPart { size, etag, checksum, .. } = part;
        Ok(Part { number, size, etag, checksum, created })
    }
}
