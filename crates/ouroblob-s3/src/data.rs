//! How the bytes of objects and parts get to the nodes, and back. Nothing else in this crate
//! writes or reads them there.

use bytes::Bytes;
use ouroblob::objects::ByteRange;
use ouroblob::objects::Client;
use ouroblob::objects::ReaderOptions;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;

use crate::Object;
use crate::ObjectReader;
use crate::Part;
use crate::Range;
use crate::StoreError;
use crate::Writer;

/// Writes the bytes of an object to the nodes of ouroblob, and then its record.
#[derive(Debug)]
pub struct SdkObjectWriter<C, K> {
    writer: ouroblob::objects::ObjectWriter<C, K>,
}

impl<C: Catalog + 'static, K: Cluster + 'static> SdkObjectWriter<C, K> {
    pub(crate) async fn open(
        client: &Client<C, K>,
        bucket: &str,
        name: &str,
        options: ouroblob::objects::WriterOptions,
    ) -> Result<Self, StoreError> {
        Ok(Self { writer: client.object_writer(bucket, name, options).await? })
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for SdkObjectWriter<C, K> {
    type Written = Object;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        Ok(self.writer.write(data).await?)
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Object, StoreError> {
        Ok(self.writer.close(etag, checksum).await?.into())
    }
}

/// Writes the bytes of a part to the nodes of ouroblob, and then its record.
#[derive(Debug)]
pub struct SdkPartWriter<C, K> {
    writer: ouroblob::objects::PartWriter<C, K>,
}

impl<C: Catalog + 'static, K: Cluster + 'static> SdkPartWriter<C, K> {
    pub(crate) async fn open(
        client: &Client<C, K>,
        upload: &ouroblob::objects::Upload,
        part: u32,
    ) -> Result<Self, StoreError> {
        Ok(Self { writer: client.upload_writer(upload, part).await? })
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> Writer for SdkPartWriter<C, K> {
    type Written = Part;

    async fn write(&mut self, data: Bytes) -> Result<(), StoreError> {
        Ok(self.writer.write(data).await?)
    }

    async fn close(self, etag: String, checksum: Option<String>) -> Result<Part, StoreError> {
        Ok(self.writer.close(etag, checksum).await?.into())
    }
}

/// Reads an object from the nodes of ouroblob.
#[derive(Debug)]
pub struct SdkObjectReader<C, K> {
    reader: ouroblob::objects::ObjectReader<C, K>,
    object: Object,
}

impl<C: Catalog + 'static, K: Cluster + 'static> SdkObjectReader<C, K> {
    pub(crate) async fn open(
        client: &Client<C, K>,
        bucket: &str,
        name: &str,
        range: Option<Range>,
    ) -> Result<Self, StoreError> {
        let options = ReaderOptions {
            range: range.map(|range| match range {
                Range::From(first) => ByteRange::From(first),
                Range::Between(first, last) => ByteRange::Within(first..last.saturating_add(1)),
                Range::Last(length) => ByteRange::Last(length),
            }),
        };
        let reader = client.object_reader(bucket, name, options).await?;
        Ok(Self { object: reader.object().clone().into(), reader })
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> ObjectReader for SdkObjectReader<C, K> {
    fn object(&self) -> &Object {
        &self.object
    }

    async fn read(&mut self) -> Result<Option<Bytes>, StoreError> {
        Ok(self.reader.read().await?)
    }
}
