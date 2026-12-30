use std::collections::VecDeque;
use std::mem::replace;

use bytes::Bytes;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;

use crate::Client;
use crate::Error;
use crate::Object;
use crate::ReaderOptions;
use crate::chunk_reader::ChunkReader;
use crate::read_plan::ReadPlan;

/// How many chunks to read at once.
const MAX_READING: usize = 4;

/// Reads an object, or a range of it. It goes on with the same object also if that is
/// replaced meanwhile.
#[derive(Debug)]
pub struct ObjectReader<C, K> {
    client: Client<C, K>,
    object: Object,
    plan: ReadPlan,
    reading: VecDeque<ChunkReader>,
    has_failed: bool,
}

impl<C: Catalog + 'static, K: Cluster + 'static> Client<C, K> {
    /// Opens an object, to read all of it or a range.
    ///
    /// # Errors
    ///
    /// When there is no such bucket or object, the range is outside the object, or the
    /// catalog fails.
    pub async fn object_reader(
        &self,
        bucket: &str,
        name: &str,
        options: ReaderOptions,
    ) -> Result<ObjectReader<C, K>, Error> {
        let mut record = self.object_find(bucket, name).await?;
        loop {
            let size = record.size;
            let range = match &options.range {
                None => 0..size,
                Some(range) => range.resolve(size).ok_or(Error::OutsideRange { size })?,
            };
            if let Some(plan) = ReadPlan::new(&*self.catalog, bucket, name, &record, range).await? {
                let reading = VecDeque::with_capacity(MAX_READING);
                let (client, object) = (self.clone(), record.into());
                return Ok(ObjectReader { client, object, plan, reading, has_failed: false });
            }
            // Another one is there now, or none
            let last = replace(&mut record, self.object_find(bucket, name).await?);
            if last.id == record.id {
                return Err(Error::Gone);
            }
        }
    }
}

impl<C: Catalog + 'static, K: Cluster + 'static> ObjectReader<C, K> {
    /// Returns what is known about the whole object.
    pub fn object(&self) -> &Object {
        &self.object
    }

    /// Returns the next bytes, or nothing at the end.
    ///
    /// # Errors
    ///
    /// When no copy of the next bytes can be read, or the catalog fails. Nothing more
    /// can be read then.
    pub async fn read(&mut self) -> Result<Option<Bytes>, Error> {
        if self.has_failed {
            return Err(Error::Broken);
        }
        let result = self.read_next().await;
        self.has_failed = result.is_err();
        result
    }

    async fn read_next(&mut self) -> Result<Option<Bytes>, Error> {
        loop {
            while self.reading.len() < MAX_READING
                && let Some(read) = self.plan.next()
            {
                let (catalog, nodes) = (self.client.catalog.clone(), self.client.nodes.clone());
                self.reading.push_back(ChunkReader::start(catalog, nodes, read));
            }
            let Some(chunk) = self.reading.front_mut() else { return Ok(None) };
            if let Some(piece) = chunk.next().await? {
                return Ok(Some(piece));
            }
            self.reading.pop_front();
        }
    }
}
