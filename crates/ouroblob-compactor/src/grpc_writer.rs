use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::SinkExt;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_proto::replica;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::WriteBytes;
use ouroblob_proto::replica::WriteChunk;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::Error;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeWriter;
use crate::node_clients::in_time;

/// How many messages may wait to be sent.
const WAITING: usize = 2;

/// Writes a volume to a node.
#[derive(Debug)]
pub struct GrpcWriter {
    parts: mpsc::Sender<VolumeWriteRequest>,
    answers: Streaming<VolumeWriteResponse>,
    volume: VolumeKey,
}

impl GrpcWriter {
    pub(crate) async fn start(
        client: ReplicaClient<Channel>,
        kind: VolumeKind,
        length: u64,
    ) -> Result<Self, Error> {
        let kind = match kind {
            VolumeKind::Data => replica::VolumeKind::Data,
            VolumeKind::Parity => replica::VolumeKind::Parity,
        };
        let start = VolumeWriteStart { kind: kind.into(), length, avoid_shelves: Vec::new() };
        let (parts, receiver) = mpsc::channel(WAITING);
        let answers = in_time(client.volume_write(receiver)).await?.into_inner();
        // Known once the node has answered
        let volume = VolumeKey { shelf: ShelfId::new(0), volume: VolumeId::new(0) };
        let mut writer = Self { parts, answers, volume };
        writer.send(Part::Start(start)).await?;
        let Answer::Start(id) = writer.answer().await? else { return Err(unexpected()) };
        writer.volume = VolumeKey { shelf: ShelfId::new(id.shelf), volume: VolumeId::new(id.volume) };
        Ok(writer)
    }

    async fn send(&mut self, part: Part) -> Result<(), Error> {
        let request = VolumeWriteRequest { part: Some(part) };
        let sent =
            async { self.parts.send(request).await.map_err(|_| Status::cancelled("it takes no more")) };
        match in_time(sent).await {
            Ok(()) => Ok(()),
            // The node may have said why
            Err(error) => match in_time(self.answers.message()).await {
                Err(reason) => Err(reason),
                Ok(_) => Err(error),
            },
        }
    }

    async fn answer(&mut self) -> Result<Answer, Error> {
        in_time(self.answers.message()).await?.and_then(|answer| answer.part).ok_or_else(unexpected)
    }
}

impl VolumeWriter for GrpcWriter {
    fn volume(&self) -> VolumeKey {
        self.volume
    }

    async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        let crc32c = crc32c(&data);
        self.send(Part::Chunk(WriteChunk { owner, data, crc32c })).await?;
        let Answer::Position(position) = self.answer().await? else { return Err(unexpected()) };
        let VolumeKey { shelf, volume } = self.volume;
        Ok(Offset { shelf, volume, position })
    }

    async fn bytes_write(&mut self, data: Bytes) -> Result<(), Error> {
        self.send(Part::Bytes(WriteBytes { crc32c: crc32c(&data), data })).await
    }

    async fn close(mut self) -> Result<u64, Error> {
        self.send(Part::End(replica::VolumeWriteEnd {})).await?;
        let Answer::ClosedLength(length) = self.answer().await? else { return Err(unexpected()) };
        Ok(length)
    }
}

fn unexpected() -> Error {
    Error::Node("it has answered something else than it should".to_owned())
}
