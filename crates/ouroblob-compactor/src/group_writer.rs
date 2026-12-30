use std::mem;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use futures_util::future::try_join_all;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Encoder;
use ouroblob_group::Scheme;
use ouroblob_meta::now_ms;
use ouroblob_shelf::VolumeParser;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;
use ouroblob_types::crc32c;

use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeWriter;
use crate::compactor::Rate;
use crate::restored::PIECE;
use crate::volume_chunks::OVERHEAD;

/// How long a volume waits for its next chunk. A node gives up after 60 seconds.
const IDLE: Duration = Duration::from_secs(20);
/// About how many bytes of memory it may take to remember the chunks of a group. Those with
/// very small chunks get smaller volumes.
const MAX_MEMORY: usize = 64 << 20;
/// About what a chunk takes of that besides its owner: where it was, where it is, and that it
/// was seen.
const CHUNK_MEMORY: usize = 400;

/// Writes the volumes of a new group, each to another node. Until the catalog knows the
/// group, nobody uses them, and they are deleted like all unused volumes.
#[derive(Debug)]
pub(crate) struct GroupWriter<'a, N: Nodes> {
    nodes: &'a N,
    scheme: Scheme,
    /// A node for each volume, in the order of their numbers.
    places: Vec<NodeId>,
    /// About how many bytes a volume with data gets.
    limit: u64,
    open: Option<OpenVolume<N::Writer>>,
    /// The volumes with data that are closed.
    data: Vec<GroupVolume>,
    /// What must be in them.
    written: Vec<Vec<Written>>,
}

/// A chunk that was written: where, and the CRC of its data.
type Written = (u64, u32);

#[derive(Debug)]
struct OpenVolume<W> {
    writer: W,
    bytes: u64,
    chunks: Vec<Written>,
    /// What it takes to remember the chunks.
    memory: usize,
    /// When the node has got something last.
    last: Instant,
}

impl<'a, N: Nodes> GroupWriter<'a, N> {
    pub(crate) fn new(nodes: &'a N, scheme: Scheme, places: Vec<NodeId>, limit: u64) -> Self {
        Self { nodes, scheme, places, limit, open: None, data: Vec::new(), written: Vec::new() }
    }

    /// Writes a chunk, and returns where it will be. Nothing if the group is full.
    pub(crate) async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Option<Offset>, Error> {
        let size = data.len() as u64 + owner.len() as u64 + OVERHEAD;
        let memory = CHUNK_MEMORY + owner.len();
        let has_room = |open: &OpenVolume<_>| {
            open.bytes + size <= self.limit && open.memory + memory <= MAX_MEMORY / self.scheme.data()
        };
        if self.open.as_ref().is_some_and(|open| !has_room(open)) {
            self.volume_close().await?;
        }
        if self.open.is_none() {
            if self.data.len() == self.scheme.data() {
                return Ok(None);
            }
            self.volume_open().await?;
        }
        let open = self.open.as_mut().expect("it was just opened");
        let crc = crc32c(&data);
        let offset = open.writer.chunk_write(owner, data).await?;
        open.bytes += size;
        open.chunks.push((offset.position, crc));
        open.memory += memory;
        open.last = Instant::now();
        Ok(Some(offset))
    }

    /// Writes what is missing of the group. It is there and on disk when this returns.
    pub(crate) async fn finish(mut self, rate: &Rate) -> Result<GroupRecord, Error> {
        self.volume_close().await?;
        // A small group may have volumes without chunks
        while self.data.len() < self.scheme.data() {
            self.volume_open().await?;
            self.volume_close().await?;
        }
        let length = self.data.iter().map(|volume| volume.length).max().unwrap_or_default();
        let places = &self.places[self.scheme.data()..];
        let create = |node: &NodeId| self.nodes.volume_create(*node, VolumeKind::Parity, length);
        let mut parity = try_join_all(places.iter().map(create)).await?;
        let encoder = Encoder::new(self.scheme);
        let mut checks: Vec<_> = self
            .data
            .iter()
            .zip(mem::take(&mut self.written))
            .map(|(volume, written)| Check::new(volume, written))
            .collect();
        let mut start = 0;
        while start < length {
            let end = length.min(start + PIECE);
            rate.take((end - start) * self.data.len() as u64).await;
            let read = |volume: &GroupVolume| self.nodes.volume_read(key(volume), start..end);
            let data = try_join_all(self.data.iter().map(read)).await?;
            for (check, piece) in checks.iter_mut().zip(&data) {
                check.add(start, piece)?;
            }
            let pieces = encoder.encode(&data.iter().map(|piece| &piece[..]).collect::<Vec<_>>())?;
            let write = parity.iter_mut().zip(pieces).map(|(volume, piece)| volume.bytes_write(piece.into()));
            try_join_all(write).await?;
            start = end;
        }
        // Parity of what is wrong would make it right for good
        checks.iter().try_for_each(Check::finish)?;
        let parity = try_join_all(parity.into_iter().map(close)).await?;
        Ok(GroupRecord { id: Uuid::new_v4(), created_ms: now_ms(), data: self.data, parity })
    }

    async fn volume_open(&mut self) -> Result<(), Error> {
        let node = self.places[self.data.len()];
        let writer = self.nodes.volume_create(node, VolumeKind::Data, self.limit).await?;
        self.open =
            Some(OpenVolume { writer, bytes: 0, chunks: Vec::new(), memory: 0, last: Instant::now() });
        Ok(())
    }

    /// Returns how long the open volume may still wait for its next chunk.
    pub(crate) fn patience(&self) -> Duration {
        self.open.as_ref().map_or(IDLE, |open| IDLE.saturating_sub(open.last.elapsed()))
    }

    /// Ends the volume that is open, if there is one.
    pub(crate) async fn volume_close(&mut self) -> Result<(), Error> {
        if let Some(open) = self.open.take() {
            self.data.push(close(open.writer).await?);
            self.written.push(open.chunks);
        }
        Ok(())
    }
}

/// Checks that a volume has what was written to it, when it is read again.
struct Check {
    volume: VolumeKey,
    length: u64,
    parser: VolumeParser,
    written: std::vec::IntoIter<Written>,
}

impl Check {
    fn new(volume: &GroupVolume, written: Vec<Written>) -> Self {
        let parser = VolumeParser::new(volume.shelf, volume.volume, volume.length);
        Self { volume: key(volume), length: volume.length, parser, written: written.into_iter() }
    }

    /// Adds the bytes from `start` on. Behind the end of the volume there are zeros.
    fn add(&mut self, start: u64, bytes: &[u8]) -> Result<(), Error> {
        let left = usize::try_from(self.length.saturating_sub(start)).unwrap_or(usize::MAX);
        self.parser.push(&bytes[..left.min(bytes.len())]);
        while let Some(chunk) = self.parser.next_chunk().map_err(|error| self.damaged(error.to_string()))? {
            if self.written.next() != Some((chunk.offset.position, chunk.crc)) {
                return Err(self.damaged(format!("the chunk at {} is another one", chunk.offset)));
            }
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        let is_all = self.parser.is_done() && self.written.as_slice().is_empty();
        if is_all { Ok(()) } else { Err(self.damaged("something is missing".to_owned())) }
    }

    fn damaged(&self, reason: String) -> Error {
        Error::Damaged { volume: self.volume, reason }
    }
}

async fn close(writer: impl VolumeWriter) -> Result<GroupVolume, Error> {
    let VolumeKey { shelf, volume } = writer.volume();
    Ok(GroupVolume { shelf, volume, length: writer.close().await? })
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}
