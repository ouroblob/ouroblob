use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::future::ready;
use std::iter;
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use compio::time::sleep;
use compio::time::timeout;
use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::SinkExt;
use futures_util::future::Either;
use futures_util::future::FutureExt;
use futures_util::future::Shared;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_metrics::Calls;
use ouroblob_metrics::Counter;
use ouroblob_proto::replica;
use ouroblob_proto::replica::Chunk;
use ouroblob_proto::replica::ChunkCheckRequest;
use ouroblob_proto::replica::ChunkCheckResponse;
use ouroblob_proto::replica::ChunkInfo;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::ChunkState;
use ouroblob_proto::replica::ClockRequest;
use ouroblob_proto::replica::ClockResponse;
use ouroblob_proto::replica::ExpectedChunk;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeDeleteResponse;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeReadResponse;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_proto::replica::replica_server::Replica;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;
use ouroblob_shelf::DataWriter;
use ouroblob_shelf::Error;
use ouroblob_shelf::ParityWriter;
use ouroblob_shelf::RawVolume;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::Volume;
use ouroblob_shelf::VolumeKind;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::slot::NodeShelves;
use crate::slot::stopping;
use crate::slot::verdict;

/// Where the first chunk of a volume begins.
const PAGE: u64 = 4096;
/// How long all reads past the memory of the system may take when volumes are listed. The list
/// must be there within a minute.
const LIST_FOR: Duration = Duration::from_secs(10);
/// How many volumes are looked at, at the same time.
const VOLUMES: usize = 16;
/// How many chunks are found before the client takes them.
const CHUNKS: usize = 64;
/// The most bytes of a volume that a message has. It is a multiple of what a volume checks at
/// once.
const PIECE: u64 = 1 << 20;
/// How many pieces are read at the same time.
const READ_AT_ONCE: usize = 4;
/// How long a client may take for its next message. Its volume keeps space, and its shelf
/// open.
const PATIENCE: Duration = Duration::from_secs(60);
/// The most chunks that are checked for one call.
const MAX_CHECKS: usize = 1024;
/// How long a call checks chunks.
const CHECK_FOR: Duration = Duration::from_secs(5);
/// How much longer than each look at a chunk the disk is left to others after it.
const REST_FACTOR: u32 = 3;

/// The volumes that others have written, the pieces of volumes that they have read, and the
/// volumes that they have deleted.
pub(crate) static WRITES: Calls = Calls::new();
pub(crate) static READS: Calls = Calls::new();
pub(crate) static DELETES: Calls = Calls::new();
pub(crate) static WRITTEN_BYTES: Counter = Counter::new();
pub(crate) static READ_BYTES: Counter = Counter::new();

/// Asks the node for a shelf that gets a whole volume.
#[derive(Debug)]
pub(crate) struct PlaceRequest {
    /// About how large it will be.
    pub(crate) len: u64,
    /// The shelves that must not have it.
    pub(crate) avoid: Vec<ShelfId>,
    /// Whether it may be one that takes from what users leave free.
    pub(crate) frees_space: bool,
    /// Where the answer goes.
    pub(crate) answer: oneshot::Sender<Result<Reservation, ouroblob_node::Error>>,
}

/// What the calls of other nodes share.
#[derive(Debug)]
pub(crate) struct ReplicaSlot {
    node: UnboundedSender<PlaceRequest>,
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
    /// The disks of those that get no new data.
    closed: RefCell<HashSet<Uuid>>,
    stop: RefCell<Option<oneshot::Sender<()>>>,
    /// Is done once the slot stops.
    stopped: Shared<oneshot::Receiver<()>>,
}

impl ReplicaSlot {
    pub(crate) fn new(node: UnboundedSender<PlaceRequest>) -> Self {
        let (stop, stopped) = oneshot::channel();
        let (shelves, closed) = Default::default();
        Self { node, shelves, closed, stop: RefCell::new(Some(stop)), stopped: stopped.shared() }
    }

    /// Returns a shelf that a caller has asked for.
    fn shelf(&self, id: ShelfId) -> Result<Shelf, Status> {
        let shelf = self.shelves.borrow().get(&id).cloned();
        shelf.ok_or_else(|| Status::failed_precondition(format!("shelf {id} is not on this node")))
    }

    /// Fails if the node has let go of a shelf, also if another one has its id now.
    fn check_shelf(&self, id: ShelfId, uuid: Uuid) -> Result<(), Status> {
        match self.shelves.borrow().get(&id) {
            Some(shelf) if shelf.info().uuid == uuid => Ok(()),
            _ => Err(Status::unavailable(format!("shelf {id} went away"))),
        }
    }
}

impl Mailbox for ReplicaSlot {
    type Message = NodeShelves;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: NodeShelves) {
        self.shelves.replace(shelves.all.into_iter().map(|shelf| (shelf.info().id, shelf)).collect());
        self.closed.replace(shelves.closed);
    }

    /// Whoever writes a volume may take long.
    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        self.stop.take();
    }
}

/// A volume whose chunks are checked.
#[allow(clippy::large_enum_variant, reason = "there is only one for each call")]
enum Opened {
    /// It is read past the cache of the system.
    Closed(RawVolume),
    /// Somebody still writes to it.
    Written(Volume),
}

/// What a node does for the others.
#[derive(Debug)]
pub(crate) struct ReplicaService {
    pub(crate) slot: SlotContext<ReplicaSlot>,
}

impl ReplicaService {
    /// Returns the shelf that has a volume.
    fn find(&self, id: Option<replica::VolumeId>) -> Result<(Shelf, VolumeId), Status> {
        let id = id.ok_or_else(|| Status::invalid_argument("the id is missing"))?;
        Ok((self.slot.local().shelf(ShelfId::new(id.shelf))?, VolumeId::new(id.volume)))
    }
}

/// How far the writing of a volume is.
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

impl Replica for ReplicaService {
    type VolumeListStream = LocalBoxStream<'static, Result<replica::Volume, Status>>;

    async fn volume_list(
        &self,
        request: Request<VolumeListRequest>,
    ) -> Result<Response<Self::VolumeListStream>, Status> {
        let shelf = self.slot.local().shelf(ShelfId::new(request.into_inner().shelf))?;
        // The node reserves no volumes there any more once this slot knows, and those from before
        // count as being written. First, so that the list has all of them
        let shelf_closed =
            self.slot.local().closed.borrow().contains(&shelf.info().uuid) && shelf.load().writing == 0;
        let (ids, disk) = (shelf.volume_ids(), shelf.clone());
        let look_at = move |id: VolumeId| {
            let shelf = shelf.clone();
            async move {
                let place = Some(replica::VolumeId { shelf: shelf.info().id.get(), volume: id.get() });
                let mut found = shelf.volume_info(id).await;
                if let Ok(info) = &found
                    && info.kind == VolumeKind::Data
                    && !info.in_use
                    // Without its header, no chunk can be read
                    && let Err(error) = shelf.volume_open(id).await
                {
                    found = Err(error);
                }
                match found {
                    Ok(info) => {
                        let kind = match info.kind {
                            VolumeKind::Data => replica::VolumeKind::Data,
                            VolumeKind::Parity => replica::VolumeKind::Parity,
                        };
                        let closed = !info.in_use;
                        let closed_ms = if closed { info.closed_ms } else { 0 };
                        let (kind, length, abandoned) = (kind.into(), info.len, closed && !info.closed);
                        let volume = replica::Volume {
                            id: place,
                            kind,
                            length,
                            closed,
                            closed_ms,
                            abandoned,
                            ..Default::default()
                        };
                        Some(Ok(volume))
                    }
                    // Deleted in the meantime
                    Err(Error::NoVolume { .. }) => None,
                    Err(error) => {
                        // The others must be found all the same. Nobody knows what this one has,
                        // or since when, but it must not look as if it were in use
                        tracing::warn!(%error, "can't look at volume {id}");
                        // What a newer version has written is fine, and nobody has to save it
                        let abandoned = !matches!(error, Error::Newer { .. });
                        let unknown = replica::Volume::default();
                        Some(Ok(replica::Volume { id: place, closed: true, abandoned, ..unknown }))
                    }
                }
            }
        };
        let volumes = stream::iter(ids).map(look_at).buffered(VOLUMES).filter_map(ready);
        let last = shelf_closed.then(|| Ok(replica::Volume { shelf_closed, ..Default::default() }));
        let volumes = volumes.chain(stream::iter(last));
        if !disk.load().failing {
            return Ok(Response::new(volumes.boxed_local()));
        }
        // The system can have the header and the footer in memory long after the disk has died, so
        // this reads something past that. An error that was over soon does no harm here
        let mut volumes: Vec<Result<replica::Volume, Status>> = volumes.collect().await;
        let is_closed = |volume: &replica::Volume| volume.closed && !volume.abandoned;
        let mut closed: Vec<_> = (0..volumes.len()).collect();
        closed.retain(|index| volumes[*index].as_ref().is_ok_and(is_closed));
        // Each time others are the first, as there may be too many
        let first = Uuid::new_v4().as_u128() % closed.len().max(1) as u128;
        closed.rotate_left(first as usize);
        let is_dead = async |index: &usize| {
            let id = volumes[*index].as_ref().ok()?.id?;
            let read =
                async { disk.volume_open_raw(VolumeId::new(id.volume)).await?.read(PAGE..PAGE + 1).await };
            matches!(read.await, Err(Error::Io { .. } | Error::Damaged { .. })).then_some(*index)
        };
        let mut dead = Vec::new();
        let look = async {
            // Only one read waits for a disk that hangs
            let Some((first, others)) = closed.split_first() else { return };
            dead.extend(is_dead(first).await);
            let mut found = pin!(stream::iter(others).map(is_dead).buffer_unordered(VOLUMES));
            while let Some(index) = found.next().await {
                dead.extend(index);
            }
        };
        // The rest stays as it was: a disk that hangs may go on
        _ = timeout(LIST_FOR, look).await;
        for index in dead {
            let Ok(volume) = &mut volumes[index] else { continue };
            tracing::warn!("can't read volume {} from its disk", volume.id.unwrap_or_default().volume);
            *volume = replica::Volume { id: volume.id, closed: true, abandoned: true, ..Default::default() };
        }
        Ok(Response::new(stream::iter(volumes).boxed_local()))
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
        let (mut sender, found) = mpsc::channel(CHUNKS);
        let send = async move {
            let mut chunks = volume.chunks().await;
            while let Some(chunk) = chunks.next().await {
                let found = match chunk {
                    Ok(chunk) => Some(Found::Chunk(ChunkInfo {
                        position: chunk.offset.position,
                        length: u32::try_from(chunk.len).expect("no chunk is so long"),
                        owner: chunk.owner,
                    })),
                    // It is there, but nobody here can say more
                    Err(Error::Newer { .. }) => None,
                    Err(error) => Some(Found::Damaged(error.to_string())),
                };
                if sender.send(Ok(Chunk { result: found })).await.is_err() {
                    return;
                }
            }
        };
        // It goes on only while somebody asks for the chunks
        let send = send.into_stream().filter_map(|()| ready(None));
        Ok(Response::new(stream::select(found, send).boxed_local()))
    }

    async fn volume_delete(
        &self,
        request: Request<VolumeDeleteRequest>,
    ) -> Result<Response<VolumeDeleteResponse>, Status> {
        let since = Instant::now();
        let (shelf, id) = self.find(request.into_inner().id)?;
        let deleted = match shelf.volume_delete(id).await {
            Ok(()) | Err(Error::NoVolume { .. }) => Ok(Response::new(VolumeDeleteResponse {})),
            Err(error) => Err(status(&error)),
        };
        DELETES.add(since, verdict(&deleted));
        deleted
    }

    type VolumeWriteStream = LocalBoxStream<'static, Result<VolumeWriteResponse, Status>>;

    /// If the stream is dropped before the end, or fails, nothing stays of the volume. Once the end
    /// has come, the volume is finished also if nobody waits for that.
    async fn volume_write(
        &self,
        request: Request<Streaming<VolumeWriteRequest>>,
    ) -> Result<Response<Self::VolumeWriteStream>, Status> {
        let write = Some((self.slot.clone(), request.into_inner(), State::New, Instant::now()));
        let answers = stream::unfold(write, async |write| {
            let (slot, mut parts, mut state, since) = write?;
            // Takes parts until there is something to answer
            let answer = async {
                let slot = slot.local();
                loop {
                    let part = {
                        let part = pin!(timeout(PATIENCE, parts.message()));
                        match select(slot.stopped.clone(), part).await {
                            Either::Left(_) => return Err(stopping()),
                            Either::Right((part, _)) => part,
                        }
                    };
                    let part =
                        part.map_err(|_| Status::deadline_exceeded("nothing has come for a minute"))??;
                    let part =
                        part.ok_or_else(|| Status::aborted("the stream has ended before the volume"))?;
                    if let State::Open(shelf, uuid, _) = state {
                        slot.check_shelf(shelf, uuid)?;
                    }
                    let part = part.part;
                    let part =
                        part.ok_or_else(|| Status::invalid_argument("a part is empty, or not known here"))?;
                    match (&mut state, part) {
                        (State::New, Part::Start(start)) => {
                            let kind = start.kind();
                            if kind == replica::VolumeKind::Unset {
                                return Err(Status::invalid_argument("the kind of the volume is missing"));
                            }
                            let place = {
                                let avoid = start.avoid_shelves.into_iter().map(ShelfId::new).collect();
                                let (answer, answered) = oneshot::channel();
                                let (len, frees_space) = (start.length, start.frees_space);
                                let place = PlaceRequest { len, avoid, frees_space, answer };
                                slot.node.unbounded_send(place).map_err(|_| stopping())?;
                                let place = answered.await.map_err(|_| stopping())?;
                                place.map_err(|error| Status::resource_exhausted(error.to_string()))?
                            };
                            let (shelf, uuid) = (place.shelf().info().id, place.shelf().info().uuid);
                            let (writer, volume) = match kind {
                                replica::VolumeKind::Parity => {
                                    let writer =
                                        place.parity_writer().await.map_err(|error| status(&error))?;
                                    let id = writer.id();
                                    (Writer::Parity(writer), id)
                                }
                                _ => {
                                    let writer = place.data_writer().await.map_err(|error| status(&error))?;
                                    let id = writer.id();
                                    (Writer::Data(writer), id)
                                }
                            };
                            state = State::Open(shelf, uuid, writer);
                            let id = replica::VolumeId { shelf: shelf.get(), volume: volume.get() };
                            return Ok(Answer::Start(id));
                        }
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
                        (State::Open(..), Part::End(_)) => {
                            let State::Open(shelf, uuid, writer) = mem::replace(&mut state, State::Ended)
                            else {
                                return Err(Status::internal("no volume is open"));
                            };
                            let closed = match writer {
                                Writer::Data(writer) => writer.close().await,
                                Writer::Parity(writer) => writer.close().await,
                            };
                            let length = closed.map_err(|error| status(&error))?;
                            // Nobody finds it there otherwise
                            slot.check_shelf(shelf, uuid)?;
                            return Ok(Answer::ClosedLength(length));
                        }
                        _ => return Err(Status::invalid_argument("this part doesn't belong here")),
                    }
                }
            };
            let answer = answer.await;
            if !matches!(answer, Ok(Answer::Start(_) | Answer::Position(_))) {
                WRITES.add(since, verdict(&answer));
            }
            match answer {
                Ok(answer) => {
                    if let Answer::ClosedLength(length) = answer {
                        WRITTEN_BYTES.add(length);
                    }
                    let is_last = matches!(answer, Answer::ClosedLength(_));
                    let next = (!is_last).then_some((slot, parts, state, since));
                    Some((Ok(VolumeWriteResponse { part: Some(answer) }), next))
                }
                Err(status) => Some((Err(status), None)),
            }
        });
        Ok(Response::new(answers.boxed_local()))
    }

    type VolumeReadStream = LocalBoxStream<'static, Result<VolumeReadResponse, Status>>;

    async fn volume_read(
        &self,
        request: Request<VolumeReadRequest>,
    ) -> Result<Response<Self::VolumeReadStream>, Status> {
        let VolumeReadRequest { id, mut start, length } = request.into_inner();
        let (shelf, id) = self.find(id)?;
        let end = start.checked_add(length).ok_or_else(|| Status::out_of_range("the range is too long"))?;
        let volume = Rc::new(shelf.volume_open_raw(id).await.map_err(|error| status(&error))?);
        // They end at multiples of a piece, so that nothing is read twice
        let pieces = iter::from_fn(move || {
            let from = start;
            start = (from / PIECE + 1).saturating_mul(PIECE).min(end);
            (from < end).then_some(from..start)
        });
        let read = move |piece| {
            let volume = volume.clone();
            async move {
                let since = Instant::now();
                let read = volume.read(piece).await.map_err(|error| status(&error));
                READS.add(since, verdict(&read));
                let data = read?;
                READ_BYTES.add(data.len() as u64);
                Ok(VolumeReadResponse { crc32c: crc32c::crc32c(&data), data })
            }
        };
        Ok(Response::new(stream::iter(pieces).map(read).buffered(READ_AT_ONCE).boxed_local()))
    }

    async fn clock(&self, _: Request<ClockRequest>) -> Result<Response<ClockResponse>, Status> {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        Ok(Response::new(ClockResponse { now_ms: since.as_millis() as u64 }))
    }

    async fn chunk_check(
        &self,
        request: Request<ChunkCheckRequest>,
    ) -> Result<Response<ChunkCheckResponse>, Status> {
        let ChunkCheckRequest { shelf: id, chunks } = request.into_inner();
        if chunks.len() > MAX_CHECKS {
            return Err(Status::invalid_argument(format!("only {MAX_CHECKS} chunks can be checked at once")));
        }
        let (id, slot) = (ShelfId::new(id), self.slot.local());
        let shelf = slot.shelf(id)?;
        let mut states = vec![ChunkState::NotChecked; chunks.len()];
        // In their order on the disk
        let mut order: Vec<_> = (0..chunks.len()).collect();
        order.sort_unstable_by_key(|index| (chunks[*index].volume, chunks[*index].position));
        let started = Instant::now();
        let state = |error: &Error| match error {
            Error::OtherChunk { .. } => ChunkState::Other,
            Error::Damaged { .. } | Error::Invalid { .. } => ChunkState::Damaged,
            Error::NoVolume { .. } | Error::NoChunk { .. } => ChunkState::Missing,
            // Whoever knows more has to look at it
            Error::Newer { .. } => ChunkState::NotChecked,
            _ => ChunkState::Unreadable,
        };
        let mut open: Option<(u64, Result<Opened, ChunkState>)> = None;
        for index in order {
            if started.elapsed() >= CHECK_FOR {
                break;
            }
            let ExpectedChunk { volume, position, crc32c } = chunks[index];
            let began = Instant::now();
            let volume = match open.take() {
                Some((id, last)) if id == volume => last,
                _ => {
                    let id = VolumeId::new(volume);
                    let opened = async {
                        // This also checks the start of the volume, without which nobody can read it
                        let volume = shelf.volume_open(id).await?;
                        match shelf.volume_open_raw(id).await {
                            // What was just written may not be on the disk yet
                            Err(Error::NotClosed { .. }) => Ok(Opened::Written(volume)),
                            opened => opened.map(Opened::Closed),
                        }
                    };
                    opened.await.map_err(|error| state(&error))
                }
            };
            states[index] = match &volume {
                Ok(open) => {
                    let checked = match open {
                        Opened::Closed(volume) => volume.check_header(position, crc32c).await,
                        Opened::Written(volume) => {
                            let offset = Offset { shelf: id, volume: volume.id(), position };
                            // None of its data, so it reads only what comes before
                            volume.read_expected(offset, crc32c, Some(0..0)).await.map(|_| ())
                        }
                    };
                    checked.map_or_else(|error| state(&error), |()| ChunkState::Same)
                }
                Err(state) => *state,
            };
            open = Some((chunks[index].volume, volume));
            sleep(REST_FACTOR * began.elapsed()).await;
        }
        // A disk that is pulled out just now doesn't mean that anything is gone
        if states.contains(&ChunkState::Missing) {
            shelf.stats().await.map_err(|error| status(&error))?;
        }
        slot.check_shelf(id, shelf.info().uuid)?;
        Ok(Response::new(ChunkCheckResponse { states: states.into_iter().map(i32::from).collect() }))
    }
}

/// What another node is told when something fails.
fn status(error: &Error) -> Status {
    let reason = error.to_string();
    match error {
        Error::NoVolume { .. } => Status::not_found(reason),
        Error::NotClosed { .. } => Status::failed_precondition(reason),
        Error::Damaged { .. } | Error::Invalid { .. } => Status::data_loss(reason),
        // It is no damage: whoever repairs something must leave it alone
        Error::Newer { .. } => Status::unimplemented(reason),
        Error::InvalidArgument { .. } => Status::invalid_argument(reason),
        _ => Status::unavailable(reason),
    }
}
