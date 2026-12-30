use std::iter;

use bytes::Bytes;
use futures_util::stream;
use futures_util::stream::Empty;
use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ReadResponse;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_server::Ouroblob;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::slot::DataSlot;

/// The most data that a message has when a chunk is read.
const PIECE: usize = 1 << 20;

/// What a slot does for the clients that are connected to it.
#[derive(Debug)]
pub(crate) struct Service {
    slot: SlotContext<DataSlot>,
}

impl Service {
    pub(crate) fn new(slot: SlotContext<DataSlot>) -> Self {
        Self { slot }
    }
}

impl Ouroblob for Service {
    type WriteStream = Empty<Result<WriteAck, Status>>;

    async fn write(
        &self,
        _request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Self::WriteStream>, Status> {
        Err(Status::unimplemented("this node can't write yet"))
    }

    type ReadStream = LocalBoxStream<'static, Result<ReadResponse, Status>>;

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let ReadRequest { offset, start, length } = request.into_inner();
        let offset = offset.ok_or_else(|| Status::invalid_argument("the offset is missing"))?;
        let offset = Offset {
            shelf: ShelfId::new(offset.shelf),
            volume: VolumeId::new(offset.volume),
            position: offset.position,
        };
        let data = self.slot.local().reader.read(offset, start, length).await?;
        Ok(Response::new(stream::iter(pieces(data)).map(Ok).boxed_local()))
    }
}

/// Cuts data into messages, each with its CRC.
fn pieces(mut data: Bytes) -> impl Iterator<Item = ReadResponse> {
    iter::from_fn(move || {
        let piece = data.split_to(data.len().min(PIECE));
        (!piece.is_empty()).then(|| ReadResponse { crc32c: crc32c::crc32c(&piece), data: piece })
    })
}
