use std::mem::replace;
use std::rc::Rc;

use bytes::Bytes;
use bytes::BytesMut;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use futures_util::StreamExt;
use futures_util::stream::FuturesOrdered;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_meta::Cluster;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::WriteRequest;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;
use ouroblob_types::crc32c;

use crate::Error;
use crate::copies::Copies;
use crate::nodes::Nodes;

/// How many chunks may be on their way at once.
const MAX_WRITING: usize = 8;

/// Cuts data into chunks, and writes them. If it is dropped, no more is written.
#[derive(Debug)]
pub(crate) struct ChunkWriter<K> {
    copies: Rc<Copies<K>>,
    owner: Bytes,
    size: u64,
    /// The start of the next chunk.
    buffer: BytesMut,
    writing: FuturesOrdered<JoinHandle<Result<Chunk, Error>>>,
    written: Vec<Chunk>,
    /// Some data may be missing.
    is_broken: bool,
    started: Stopwatch,
}

impl<K: Cluster + 'static> ChunkWriter<K> {
    pub(crate) fn new(nodes: Rc<Nodes<K>>, replicas: u32, owner: &ChunkOwner) -> Self {
        let replicas = usize::try_from(replicas).unwrap_or(usize::MAX);
        Self {
            copies: Rc::new(Copies::new(nodes, replicas)),
            owner: Bytes::copy_from_slice(owner.as_str().as_bytes()),
            size: 0,
            buffer: BytesMut::new(),
            writing: FuturesOrdered::new(),
            written: Vec::new(),
            is_broken: false,
            started: Stopwatch::start(),
        }
    }

    /// Adds data to the end. Waits while too much of it is not confirmed yet.
    pub(crate) async fn write(&mut self, mut data: Bytes) -> Result<(), Error> {
        // If this fails, or the caller doesn't wait for its end, it stays so
        if replace(&mut self.is_broken, true) {
            return Err(Error::Broken);
        }
        self.size += data.len() as u64;
        while !data.is_empty() {
            if self.buffer.is_empty() && data.len() >= MAX_CHUNK {
                self.send(data.split_to(MAX_CHUNK)).await?;
                continue;
            }
            let piece = data.split_to(data.len().min(MAX_CHUNK - self.buffer.len()));
            if self.buffer.is_empty() && self.size > MAX_CHUNK as u64 {
                self.buffer.reserve(MAX_CHUNK);
            }
            self.buffer.extend_from_slice(&piece);
            if self.buffer.len() == MAX_CHUNK {
                let chunk = self.buffer.split().freeze();
                self.send(chunk).await?;
            }
        }
        self.is_broken = false;
        Ok(())
    }

    /// Writes the rest, and waits until everything is confirmed. Returns the number of
    /// bytes and the chunks.
    pub(crate) async fn finish(mut self) -> Result<(u64, Vec<Chunk>), Error> {
        if self.is_broken {
            return Err(Error::Broken);
        }
        let rest = self.buffer.split().freeze();
        if !rest.is_empty() {
            self.send(rest).await?;
        }
        while self.confirm().await? {}
        self.check_age()?;
        Ok((self.size, self.written))
    }

    fn check_age(&self) -> Result<(), Error> {
        if self.started.elapsed() < MAX_WRITE_TIME { Ok(()) } else { Err(Error::TooSlow) }
    }

    async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.check_age()?;
        while self.writing.len() >= MAX_WRITING {
            self.confirm().await?;
        }
        let copies = self.copies.clone();
        let (length, crc32c) = (data.len() as u64, crc32c(&data));
        let request = WriteRequest { crc32c, data, owner: self.owner.clone() };
        // As a task, it goes on while the caller gets more data
        self.writing.push_back(spawn(async move {
            let offsets = copies.write(request).await?;
            Ok(Chunk { length, crc32c, offsets })
        }));
        Ok(())
    }

    /// Waits for the next chunk to be confirmed. Returns false if all are.
    async fn confirm(&mut self) -> Result<bool, Error> {
        let Some(chunk) = self.writing.next().await else { return Ok(false) };
        self.written.push(chunk.expect("it doesn't panic, and nobody cancels it")?);
        Ok(true)
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/chunk_writer.rs"]
mod tests;
