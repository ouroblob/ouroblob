use std::mem;
use std::pin::pin;
use std::time::Duration;

use compio::time::timeout;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::Stream;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use ouroblob_proto::replica;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;
use ouroblob_shelf::DataWriter;
use ouroblob_shelf::ParityWriter;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::replica_service::status;
use crate::replica_slot::ReplicaSlot;
use crate::slot_writer::stopping;

/// How long a client may take for its next message. Its volume keeps space, and its shelf
/// open.
const PATIENCE: Duration = Duration::from_secs(60);

/// Writes one volume of what a client sends, and returns what it is told. If this is
/// dropped before the end, or fails, nothing stays.
pub(crate) fn write(
    slot: SlotContext<ReplicaSlot>,
    parts: Streaming<VolumeWriteRequest>,
) -> impl Stream<Item = Result<VolumeWriteResponse, Status>> {
    let write = VolumeWrite { slot, parts, state: State::New };
    stream::unfold(Some(write), async |write| {
        let mut write = write?;
        match write.next().await {
            Ok(answer) => {
                let is_last = matches!(answer, Answer::ClosedLength(_));
                Some((Ok(VolumeWriteResponse { part: Some(answer) }), (!is_last).then_some(write)))
            }
            Err(status) => Some((Err(status), None)),
        }
    })
}

struct VolumeWrite {
    slot: SlotContext<ReplicaSlot>,
    parts: Streaming<VolumeWriteRequest>,
    state: State,
}

#[allow(clippy::large_enum_variant, reason = "there is only one for each call")]
enum State {
    /// Nothing has come yet.
    New,
    /// With the shelf that has the volume, and its UUID.
    Open(ShelfId, Uuid, Writer),
    /// The last part has come.
    Ended,
}

enum Writer {
    Data(DataWriter),
    Parity(ParityWriter),
}

impl VolumeWrite {
    /// Takes parts until there is something to answer.
    async fn next(&mut self) -> Result<Answer, Status> {
        loop {
            let part = self.part().await?;
            match (&mut self.state, part) {
                (State::New, Part::Start(start)) => return self.start(start).await,
                (State::Open(_, _, Writer::Data(writer)), Part::Chunk(chunk)) => {
                    let offset = writer.write(chunk.owner, chunk.data, chunk.crc32c).await;
                    return Ok(Answer::Position(offset.map_err(|error| status(&error))?.position));
                }
                (State::Open(_, _, Writer::Parity(writer)), Part::Bytes(bytes)) => {
                    if crc32c::crc32c(&bytes.data) != bytes.crc32c {
                        return Err(Status::invalid_argument("the bytes don't match their CRC"));
                    }
                    writer.write(&bytes.data).await.map_err(|error| status(&error))?;
                }
                (State::Open(..), Part::End(_)) => return self.close().await,
                _ => return Err(Status::invalid_argument("this part doesn't belong here")),
            }
        }
    }

    async fn part(&mut self) -> Result<Part, Status> {
        let part = pin!(timeout(PATIENCE, self.parts.message()));
        let part = match select(self.slot.local().stopped(), part).await {
            Either::Left(_) => return Err(stopping()),
            Either::Right((part, _)) => part,
        };
        let part = part.map_err(|_| Status::deadline_exceeded("nothing has come for a minute"))??;
        let part = part.ok_or_else(|| Status::aborted("the stream has ended before the volume"))?;
        if let State::Open(shelf, uuid, _) = self.state {
            check_shelf(self.slot.local(), shelf, uuid)?;
        }
        part.part.ok_or_else(|| Status::invalid_argument("a part is empty, or not known here"))
    }

    async fn start(&mut self, start: VolumeWriteStart) -> Result<Answer, Status> {
        let kind = start.kind();
        if kind == replica::VolumeKind::Unset {
            return Err(Status::invalid_argument("the kind of the volume is missing"));
        }
        let avoid = start.avoid_shelves.into_iter().map(ShelfId::new).collect();
        let place = self.slot.local().place(start.length, avoid).await?;
        let (shelf, uuid) = (place.shelf().info().id, place.shelf().info().uuid);
        let writer = match kind {
            replica::VolumeKind::Parity => place.parity_writer().await.map(Writer::Parity),
            _ => place.data_writer().await.map(Writer::Data),
        };
        let writer = writer.map_err(|error| status(&error))?;
        let volume = match &writer {
            Writer::Data(writer) => writer.id(),
            Writer::Parity(writer) => writer.id(),
        };
        self.state = State::Open(shelf, uuid, writer);
        Ok(Answer::Start(replica::VolumeId { shelf: shelf.get(), volume: volume.get() }))
    }

    async fn close(&mut self) -> Result<Answer, Status> {
        let State::Open(shelf, uuid, writer) = mem::replace(&mut self.state, State::Ended) else {
            return Err(Status::internal("no volume is open"));
        };
        let closed = match writer {
            Writer::Data(writer) => writer.close().await,
            Writer::Parity(writer) => writer.close().await,
        };
        let length = closed.map_err(|error| status(&error))?;
        // Nobody finds it there otherwise
        check_shelf(self.slot.local(), shelf, uuid)?;
        Ok(Answer::ClosedLength(length))
    }
}

/// Fails if the node has let go of a shelf, also if another one has its id now.
fn check_shelf(slot: &ReplicaSlot, id: ShelfId, uuid: Uuid) -> Result<(), Status> {
    let now = slot.find(id).map(|shelf| shelf.info().uuid);
    if now == Some(uuid) { Ok(()) } else { Err(Status::unavailable(format!("shelf {id} went away"))) }
}
