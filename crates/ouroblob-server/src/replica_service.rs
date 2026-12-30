use std::future::ready;

use futures_channel::mpsc;
use futures_util::SinkExt;
use futures_util::future::FutureExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use ouroblob_proto::replica;
use ouroblob_proto::replica::Chunk;
use ouroblob_proto::replica::ChunkInfo;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeDeleteResponse;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeReadResponse;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_proto::replica::replica_server::Replica;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::Volume;
use ouroblob_shelf::VolumeKind;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::replica_read;
use crate::replica_slot::ReplicaSlot;
use crate::replica_write;

/// How many volumes are looked at, at the same time.
const VOLUMES: usize = 16;
/// How many chunks are found before the client takes them.
const CHUNKS: usize = 64;

/// What a node does for the others.
#[derive(Debug)]
pub(crate) struct ReplicaService {
    slot: SlotContext<ReplicaSlot>,
}

impl ReplicaService {
    pub(crate) fn new(slot: SlotContext<ReplicaSlot>) -> Self {
        Self { slot }
    }

    /// Returns the shelf that has a volume.
    fn find(&self, id: Option<replica::VolumeId>) -> Result<(Shelf, VolumeId), Status> {
        let id = id.ok_or_else(|| Status::invalid_argument("the id is missing"))?;
        Ok((self.slot.local().shelf(ShelfId::new(id.shelf))?, VolumeId::new(id.volume)))
    }
}

impl Replica for ReplicaService {
    type VolumeListStream = LocalBoxStream<'static, Result<replica::Volume, Status>>;

    async fn volume_list(
        &self,
        request: Request<VolumeListRequest>,
    ) -> Result<Response<Self::VolumeListStream>, Status> {
        let shelf = self.slot.local().shelf(ShelfId::new(request.into_inner().shelf))?;
        let ids = shelf.volume_ids().await.map_err(|error| status(&error))?;
        let volumes = stream::iter(ids).map(move |id| look_at(shelf.clone(), id)).buffered(VOLUMES);
        Ok(Response::new(volumes.filter_map(|volume| ready(volume.map(Ok))).boxed_local()))
    }

    type ChunkListStream = LocalBoxStream<'static, Result<Chunk, Status>>;

    async fn chunk_list(
        &self,
        request: Request<ChunkListRequest>,
    ) -> Result<Response<Self::ChunkListStream>, Status> {
        let (shelf, id) = self.find(request.into_inner().id)?;
        let info = shelf.volume_info(id).await.map_err(|error| status(&error))?;
        if info.in_use {
            return Err(Status::failed_precondition("the volume may still be written to"));
        }
        if info.kind == VolumeKind::Parity {
            return Err(Status::failed_precondition("the volume has parity, and no chunks"));
        }
        let volume = shelf.volume_open(id).await.map_err(|error| status(&error))?;
        let (sender, chunks) = mpsc::channel(CHUNKS);
        // It goes on only while somebody asks for the chunks
        let send = send_chunks(volume, sender).into_stream().filter_map(|()| ready(None));
        Ok(Response::new(stream::select(chunks.map(Ok), send).boxed_local()))
    }

    async fn volume_delete(
        &self,
        request: Request<VolumeDeleteRequest>,
    ) -> Result<Response<VolumeDeleteResponse>, Status> {
        let (shelf, id) = self.find(request.into_inner().id)?;
        match shelf.volume_delete(id).await {
            Ok(()) | Err(Error::NoVolume { .. }) => Ok(Response::new(VolumeDeleteResponse {})),
            Err(error) => Err(status(&error)),
        }
    }

    type VolumeWriteStream = LocalBoxStream<'static, Result<VolumeWriteResponse, Status>>;

    async fn volume_write(
        &self,
        request: Request<Streaming<VolumeWriteRequest>>,
    ) -> Result<Response<Self::VolumeWriteStream>, Status> {
        Ok(Response::new(replica_write::write(self.slot.clone(), request.into_inner()).boxed_local()))
    }

    type VolumeReadStream = LocalBoxStream<'static, Result<VolumeReadResponse, Status>>;

    async fn volume_read(
        &self,
        request: Request<VolumeReadRequest>,
    ) -> Result<Response<Self::VolumeReadStream>, Status> {
        let VolumeReadRequest { id, start, length } = request.into_inner();
        let (shelf, id) = self.find(id)?;
        let end = start.checked_add(length).ok_or_else(|| Status::out_of_range("the range is too long"))?;
        let volume = shelf.volume_open_raw(id).await.map_err(|error| status(&error))?;
        Ok(Response::new(replica_read::read(volume, start..end).boxed_local()))
    }
}

/// Returns what a volume is like, or nothing if it was deleted in the meantime.
async fn look_at(shelf: Shelf, id: VolumeId) -> Option<replica::Volume> {
    let place = Some(replica::VolumeId { shelf: shelf.info().id.get(), volume: id.get() });
    let looked_at = async {
        let info = shelf.volume_info(id).await?;
        if info.kind == VolumeKind::Data && !info.in_use {
            // Without its header, no chunk can be read
            shelf.volume_open(id).await?;
        }
        Ok(info)
    };
    match looked_at.await {
        Ok(info) => {
            let kind = match info.kind {
                VolumeKind::Data => replica::VolumeKind::Data,
                VolumeKind::Parity => replica::VolumeKind::Parity,
            };
            let closed = !info.in_use;
            let closed_ms = if closed { info.closed_ms } else { 0 };
            let (kind, length, abandoned) = (kind.into(), info.len, closed && !info.closed);
            Some(replica::Volume { id: place, kind, length, closed, closed_ms, abandoned })
        }
        Err(Error::NoVolume { .. }) => None,
        Err(error) => {
            // The others must be found all the same. Nobody knows what this one has, or since
            // when, but it must not look as if it were in use
            tracing::warn!(%error, "can't look at volume {id}");
            let unknown = replica::Volume::default();
            Some(replica::Volume { id: place, closed: true, abandoned: true, ..unknown })
        }
    }
}

/// Goes through the chunks of a volume.
async fn send_chunks(volume: Volume, mut sender: mpsc::Sender<Chunk>) {
    let mut chunks = volume.chunks().await;
    while let Some(chunk) = chunks.next().await {
        let found = match chunk {
            Ok(chunk) => Found::Chunk(ChunkInfo {
                position: chunk.offset.position,
                length: u32::try_from(chunk.len).expect("no chunk is so long"),
                owner: chunk.owner,
            }),
            Err(error) => Found::Damaged(error.to_string()),
        };
        if sender.send(Chunk { result: Some(found) }).await.is_err() {
            return;
        }
    }
}

/// What another node is told when something fails.
pub(crate) fn status(error: &Error) -> Status {
    let reason = error.to_string();
    match error {
        Error::NoVolume { .. } => Status::not_found(reason),
        Error::NotClosed { .. } => Status::failed_precondition(reason),
        Error::Damaged { .. } | Error::Invalid { .. } => Status::data_loss(reason),
        Error::InvalidArgument { .. } => Status::invalid_argument(reason),
        _ => Status::unavailable(reason),
    }
}
