use std::collections::VecDeque;
use std::mem::replace;

use bytes::Bytes;
use futures_util::FutureExt;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_proto::MAX_CHUNK;

use crate::Client;
use crate::Error;
use crate::Object;
use crate::ReaderOptions;
use crate::chunk_reader::ChunkReader;
use crate::read_plan::ReadPlan;

/// How much is read at once at first, and always at least.
const PIECE: u64 = 1 << 20;
/// How far to read ahead at first.
const MIN_AHEAD: u64 = 2 * PIECE;
/// How far to read ahead at most.
const MAX_AHEAD: u64 = 4 * MAX_CHUNK as u64;

/// Reads an object, or a range of it. It goes on with the same object also if that is
/// replaced meanwhile.
#[derive(Debug)]
pub struct ObjectReader<C, K> {
    client: Client<C, K>,
    object: Object,
    plan: ReadPlan,
    reading: VecDeque<ChunkReader>,
    /// How far to read ahead now.
    ahead: u64,
    /// How many bytes the caller hasn't taken yet of what is being read, and how many it
    /// has.
    untaken: u64,
    taken: u64,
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
        let (mut record, mut is_fresh) = (self.object_find(bucket, name, Read::Cached).await?, false);
        loop {
            let size = record.size;
            let range = match &options.range {
                None => Some(0..size),
                Some(range) => range.resolve(size),
            };
            if range.is_none() && is_fresh {
                return Err(Error::OutsideRange { size });
            }
            if let Some(range) = range
                && let Some(plan) = ReadPlan::new(&*self.catalog, bucket, name, &record, range).await?
            {
                let (client, object) = (self.clone(), record.into());
                return Ok(ObjectReader {
                    client,
                    object,
                    plan,
                    reading: VecDeque::new(),
                    ahead: MIN_AHEAD,
                    untaken: 0,
                    taken: 0,
                    has_failed: false,
                });
            }
            // Another one is there now, or none, or only this process didn't know it
            let last = replace(&mut record, self.object_find(bucket, name, Read::Fresh).await?);
            if replace(&mut is_fresh, true) && last.id == record.id {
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
            self.read_ahead();
            let Some(chunk) = self.reading.front_mut() else { return Ok(None) };
            let piece = match chunk.next().now_or_never() {
                Some(piece) => piece?,
                None => {
                    // The caller is faster than the nodes. One that takes little gets no
                    // more than that ahead
                    let ahead = self.ahead.max(self.taken).min(2 * self.ahead);
                    self.ahead = ahead.min(MAX_AHEAD);
                    self.read_ahead();
                    self.reading.front_mut().expect("it was there").next().await?
                }
            };
            if let Some(piece) = piece {
                self.untaken -= piece.len() as u64;
                self.taken += piece.len() as u64;
                return Ok(Some(piece));
            }
            self.reading.pop_front();
        }
    }

    /// Starts to read what comes next, as far as the budget allows it, but always one
    /// piece. Everything that is asked for is taken from the nodes at once: they share
    /// a connection with others, who would have to wait for it.
    fn read_ahead(&mut self) {
        let size = (self.ahead / 4).clamp(PIECE, MAX_CHUNK as u64);
        while let Some(mut length) = self.plan.next_length(size) {
            let is_needed = self.reading.is_empty();
            if !is_needed && self.untaken + length > self.ahead {
                return;
            }
            let buffers = match self.client.buffers.try_take(length) {
                Some(buffers) => buffers,
                None if is_needed => {
                    length = length.min(PIECE);
                    self.client.buffers.take(length)
                }
                None => return,
            };
            let Some(read) = self.plan.next(length) else { return };
            let (catalog, nodes) = (self.client.catalog.clone(), self.client.nodes.clone());
            self.reading.push_back(ChunkReader::start(catalog, nodes, read, buffers));
            self.untaken += length;
        }
    }
}
