use std::iter;

use bytes::Bytes;
use futures_util::stream;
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
/// How many chunks of a stream are written at the same time. The next ones wait at the
/// client.
const CHUNKS: usize = 8;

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
    type WriteStream = LocalBoxStream<'static, Result<WriteAck, Status>>;

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Self::WriteStream>, Status> {
        let writer = self.slot.local().writer.clone();
        let acks = request.into_inner().map(move |chunk| {
            let writer = writer.clone();
            async move {
                let Offset { shelf, volume, position } = writer.write(chunk?).await?;
                let offset = ouroblob_proto::Offset { shelf: shelf.get(), volume: volume.get(), position };
                Ok(WriteAck { offset: Some(offset) })
            }
        });
        Ok(Response::new(acks.buffered(CHUNKS).boxed_local()))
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
