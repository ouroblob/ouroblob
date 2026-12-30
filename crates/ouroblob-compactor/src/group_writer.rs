use bytes::Bytes;
use futures_util::future::try_join_all;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_group::Encoder;
use ouroblob_group::Scheme;
use ouroblob_meta::now_ms;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;

use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeWriter;
use crate::rate::Rate;
use crate::restored::PIECE;

/// About what a chunk takes besides its data and its owner.
const OVERHEAD: u64 = 256;
/// The most chunks that a volume gets, as it must be remembered where each of them is.
const MAX_CHUNKS: usize = 100_000;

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
}

#[derive(Debug)]
struct OpenVolume<W> {
    writer: W,
    bytes: u64,
    chunks: usize,
}

impl<'a, N: Nodes> GroupWriter<'a, N> {
    pub(crate) fn new(nodes: &'a N, scheme: Scheme, places: Vec<NodeId>, limit: u64) -> Self {
        Self { nodes, scheme, places, limit, open: None, data: Vec::new() }
    }

    /// Writes a chunk, and returns where it will be. Nothing if the group is full.
    pub(crate) async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Option<Offset>, Error> {
        let size = data.len() as u64 + owner.len() as u64 + OVERHEAD;
        if self.open.as_ref().is_some_and(|open| open.bytes + size > self.limit || open.chunks == MAX_CHUNKS)
        {
            self.volume_close().await?;
        }
        if self.open.is_none() {
            if self.data.len() == self.scheme.data() {
                return Ok(None);
            }
            self.volume_open().await?;
        }
        let open = self.open.as_mut().expect("it was just opened");
        let offset = open.writer.chunk_write(owner, data).await?;
        open.bytes += size;
        open.chunks += 1;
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
        let mut start = 0;
        while start < length {
            let end = length.min(start + PIECE);
            rate.take((end - start) * self.data.len() as u64).await;
            let read = |volume: &GroupVolume| self.nodes.volume_read(key(volume), start..end);
            let data = try_join_all(self.data.iter().map(read)).await?;
            let pieces = encoder.encode(&data.iter().map(|piece| &piece[..]).collect::<Vec<_>>())?;
            let write = parity.iter_mut().zip(pieces).map(|(volume, piece)| volume.bytes_write(piece.into()));
            try_join_all(write).await?;
            start = end;
        }
        let parity = try_join_all(parity.into_iter().map(close)).await?;
        Ok(GroupRecord { id: Uuid::new_v4(), created_ms: now_ms(), data: self.data, parity })
    }

    async fn volume_open(&mut self) -> Result<(), Error> {
        let node = self.places[self.data.len()];
        let writer = self.nodes.volume_create(node, VolumeKind::Data, self.limit).await?;
        self.open = Some(OpenVolume { writer, bytes: 0, chunks: 0 });
        Ok(())
    }

    async fn volume_close(&mut self) -> Result<(), Error> {
        if let Some(open) = self.open.take() {
            self.data.push(close(open.writer).await?);
        }
        Ok(())
    }
}

async fn close(writer: impl VolumeWriter) -> Result<GroupVolume, Error> {
    let VolumeKey { shelf, volume } = writer.volume();
    Ok(GroupVolume { shelf, volume, length: writer.close().await? })
}

fn key(volume: &GroupVolume) -> VolumeKey {
    VolumeKey { shelf: volume.shelf, volume: volume.volume }
}
