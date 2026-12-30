use futures_util::stream::Pending;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use ouroblob_proto::replica;
use ouroblob_proto::replica::Chunk;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeDeleteResponse;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeReadResponse;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::replica_server::Replica;

use crate::replica_slot::ReplicaSlot;

/// What a node does for the others.
#[derive(Debug)]
pub(crate) struct ReplicaService {
    #[expect(dead_code, reason = "the next patch uses it")]
    slot: SlotContext<ReplicaSlot>,
}

impl ReplicaService {
    pub(crate) fn new(slot: SlotContext<ReplicaSlot>) -> Self {
        Self { slot }
    }
}

impl Replica for ReplicaService {
    type VolumeListStream = Pending<Result<replica::Volume, Status>>;

    async fn volume_list(
        &self,
        _request: Request<VolumeListRequest>,
    ) -> Result<Response<Self::VolumeListStream>, Status> {
        Err(Status::unimplemented("not there yet"))
    }

    type ChunkListStream = Pending<Result<Chunk, Status>>;

    async fn chunk_list(
        &self,
        _request: Request<ChunkListRequest>,
    ) -> Result<Response<Self::ChunkListStream>, Status> {
        Err(Status::unimplemented("not there yet"))
    }

    async fn volume_delete(
        &self,
        _request: Request<VolumeDeleteRequest>,
    ) -> Result<Response<VolumeDeleteResponse>, Status> {
        Err(Status::unimplemented("not there yet"))
    }

    type VolumeWriteStream = Pending<Result<VolumeWriteResponse, Status>>;

    async fn volume_write(
        &self,
        _request: Request<Streaming<VolumeWriteRequest>>,
    ) -> Result<Response<Self::VolumeWriteStream>, Status> {
        Err(Status::unimplemented("not there yet"))
    }

    type VolumeReadStream = Pending<Result<VolumeReadResponse, Status>>;

    async fn volume_read(
        &self,
        _request: Request<VolumeReadRequest>,
    ) -> Result<Response<Self::VolumeReadStream>, Status> {
        Err(Status::unimplemented("not there yet"))
    }
}
