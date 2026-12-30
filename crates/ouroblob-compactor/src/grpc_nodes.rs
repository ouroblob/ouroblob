use std::ops::Range;

use bytes::Bytes;
use bytes::BytesMut;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use grpc_compio::codec::Streaming;
use ouroblob_meta::Cluster;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::replica;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::Error;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::grpc_writer::GrpcWriter;
use crate::node_clients::NodeClients;
use crate::node_clients::in_time;
use crate::node_clients::in_volume;

/// The nodes of the cluster, over the network.
#[derive(Debug)]
pub struct GrpcNodes<K> {
    clients: NodeClients<K>,
}

impl<K: Cluster> GrpcNodes<K> {
    /// Makes one that connects to a node when it is needed first.
    pub fn new(cluster: K) -> Self {
        Self { clients: NodeClients::new(cluster) }
    }

    async fn chunks(&self, volume: VolumeKey) -> Result<Streaming<replica::Chunk>, Error> {
        let request = replica::ChunkListRequest { id: Some(volume_id(volume)) };
        Ok(in_volume(volume, self.clients.replica_of(volume).await?.chunk_list(request)).await?.into_inner())
    }
}

impl<K: Cluster> Nodes for GrpcNodes<K> {
    type Writer = GrpcWriter;

    async fn volume_list(&self, shelf: ShelfId) -> Result<Vec<VolumeInfo>, Error> {
        // Any volume of the shelf will do to find it
        let client = self.clients.replica_of(VolumeKey { shelf, volume: VolumeId::new(0) }).await?;
        let request = replica::VolumeListRequest { shelf: shelf.get() };
        let mut listed = in_time(client.volume_list(request)).await?.into_inner();
        let mut volumes = Vec::new();
        while let Some(volume) = in_time(listed.message()).await? {
            volumes.extend(volume_info(&volume).filter(|info| info.key.shelf == shelf));
        }
        Ok(volumes)
    }

    fn chunk_list(&self, volume: VolumeKey) -> LocalBoxStream<'_, Result<ListedChunk, Error>> {
        let chunks = async move {
            let chunks = self.chunks(volume).await?;
            Ok::<_, Error>(stream::unfold(Some(chunks), move |chunks| next_chunk(volume, chunks)))
        };
        stream::once(chunks).try_flatten().boxed_local()
    }

    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error> {
        let request = replica::VolumeDeleteRequest { id: Some(volume_id(volume)) };
        in_time(self.clients.replica_of(volume).await?.volume_delete(request)).await?;
        Ok(())
    }

    async fn chunk_read(&self, offset: Offset, crc32c: u32) -> Result<Bytes, Error> {
        let volume = VolumeKey::from(offset);
        let client = self.clients.users_of(volume).await?;
        let replica::VolumeId { shelf, volume: id } = volume_id(volume);
        let offset = ouroblob_proto::Offset { shelf, volume: id, position: offset.position };
        let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
        let mut pieces = in_volume(volume, client.read(request)).await?.into_inner();
        let mut data = BytesMut::new();
        while let Some(piece) = in_volume(volume, pieces.message()).await? {
            if ouroblob_types::crc32c(&piece.data) != piece.crc32c {
                return Err(Error::Node("it has sent something else than it has read".to_owned()));
            }
            data.extend_from_slice(&piece.data);
        }
        Ok(data.freeze())
    }

    async fn chunk_write(&self, node: NodeId, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        let client = self.clients.users(node).await?;
        // It may take the place of one that is on disk
        let request = WriteRequest { crc32c: crc32c(&data), data, owner, sync: true };
        let mut acks = in_time(client.write(stream::iter([request]))).await?.into_inner();
        let ack = in_time(acks.message()).await?.and_then(|ack| ack.offset);
        let offset = ack.ok_or_else(|| Error::Node("it hasn't confirmed a chunk".to_owned()))?;
        // Lets the call end in order. The chunk is there, whatever happens now
        _ = in_time(acks.message()).await;
        Ok(Offset {
            shelf: ShelfId::new(offset.shelf),
            volume: VolumeId::new(offset.volume),
            position: offset.position,
        })
    }

    async fn volume_create(&self, node: NodeId, kind: VolumeKind, length: u64) -> Result<GrpcWriter, Error> {
        GrpcWriter::start(self.clients.replica(node).await?, kind, length).await
    }

    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error> {
        let (start, length) = (range.start, range.end.saturating_sub(range.start));
        let request = replica::VolumeReadRequest { id: Some(volume_id(volume)), start, length };
        let mut pieces = in_volume(volume, self.clients.replica_of(volume).await?.volume_read(request))
            .await?
            .into_inner();
        let mut data = BytesMut::new();
        while let Some(piece) = in_volume(volume, pieces.message()).await? {
            if crc32c(&piece.data) != piece.crc32c {
                return Err(Error::Node("it has sent something else than it has read".to_owned()));
            }
            data.extend_from_slice(&piece.data);
        }
        if data.len() as u64 != length {
            return Err(Error::Node("it has sent less than it should".to_owned()));
        }
        Ok(data.freeze())
    }
}

/// Returns the next chunk and the rest, or nothing after the last one or an error of the
/// node.
async fn next_chunk(
    volume: VolumeKey,
    chunks: Option<Streaming<replica::Chunk>>,
) -> Option<(Result<ListedChunk, Error>, Option<Streaming<replica::Chunk>>)> {
    let mut chunks = chunks?;
    let chunk = match in_volume(volume, chunks.message()).await {
        Ok(chunk) => chunk?,
        Err(error) => return Some((Err(error), None)),
    };
    let damaged = |reason| Err(Error::Damaged { volume, reason });
    let chunk = match chunk.result {
        Some(Found::Chunk(chunk)) => {
            let VolumeKey { shelf, volume } = volume;
            let offset = Offset { shelf, volume, position: chunk.position };
            Ok(ListedChunk { offset, length: chunk.length.into(), owner: chunk.owner })
        }
        Some(Found::Damaged(reason)) => damaged(reason),
        None => Err(Error::Unknown { volume, reason: "the node says it in a new way".to_owned() }),
    };
    Some((chunk, Some(chunks)))
}

fn volume_id(volume: VolumeKey) -> replica::VolumeId {
    replica::VolumeId { shelf: volume.shelf.get(), volume: volume.volume.get() }
}

fn volume_info(volume: &replica::Volume) -> Option<VolumeInfo> {
    let id = volume.id.as_ref()?;
    // A kind that isn't known here is of a newer version, or the volume can't be read. It is
    // there, and must never be deleted
    let is_known = volume.kind() != replica::VolumeKind::Unset;
    let kind =
        if volume.kind() == replica::VolumeKind::Parity { VolumeKind::Parity } else { VolumeKind::Data };
    Some(VolumeInfo {
        key: VolumeKey { shelf: ShelfId::new(id.shelf), volume: VolumeId::new(id.volume) },
        kind,
        length: volume.length,
        closed_ms: (is_known && volume.closed).then_some(volume.closed_ms),
        is_abandoned: volume.abandoned,
    })
}
