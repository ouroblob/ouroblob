use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::iter;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::runtime::JoinHandle;
use compio::time::sleep;
use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::future::Either;
use futures_util::future::FutureExt;
use futures_util::future::Shared;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::Code;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use lru::LruCache;
use ouroblob_metrics::Calls;
use ouroblob_metrics::Counter;
use ouroblob_metrics::Histogram;
use ouroblob_metrics::Verdict;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ReadResponse;
use ouroblob_proto::Requests;
use ouroblob_proto::Responses;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_server::Ouroblob;
use ouroblob_shelf::Error;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::SMALL_CHUNK;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::exchange::Exchange;
use crate::exchange::Exchanges;

/// Asks the node for a volume.
#[derive(Debug)]
pub(crate) struct VolumeRequest {
    /// Whether it may be one that takes from what users leave free.
    pub(crate) frees_space: bool,
    /// Where the answer goes, and whether users must not write to the volume.
    pub(crate) answer: oneshot::Sender<Result<(Reservation, bool), ouroblob_node::Error>>,
}

/// The most data that a message has when a chunk is read.
const PIECE: usize = 1 << 20;
/// How many chunks of a stream are written at the same time. The next ones wait at the
/// client.
const CHUNKS: usize = 8;
/// What part of the memory for chunks that wait is for small ones.
const SMALL_SHARE: u64 = 8;
/// How much memory the small requests of a slot have in addition to that, as a part of it.
const EXCHANGE_SHARE: u64 = 4;
/// How often a client hears that the node is still there while its chunk has no room.
const SIGN_EVERY: Duration = Duration::from_secs(3);
/// How many times it hears that, until it is told to come back later.
const SIGNS: u32 = 10;
/// After how long without a confirmed chunk the disk may hang.
const HANGS: Duration = Duration::from_secs(10);
/// How long a chunk that has room may take to come.
const GO_FOR: Duration = Duration::from_secs(20);
/// How many volumes may fail a chunk before its client is told.
const ATTEMPTS: u32 = 2;
/// How long to wait between two syncs of what was confirmed without one. The system alone
/// promises no end.
const FLUSH_EVERY: Duration = Duration::from_secs(5);
/// How often to look whether the volume is old.
const LOOK_EVERY: Duration = Duration::from_secs(60);
/// About the most that a volume gets.
const FULL: u64 = 256 << 20;
/// Leaves room for the chunks that come while the next volume is opened.
const NEARLY_FULL: u64 = 192 << 20;
/// How long a volume takes chunks once it has some. Only a closed volume can be
/// compacted.
const MAX_AGE: Duration = Duration::from_secs(60 * 60);
/// The volumes that stay open to be read: those that were read last.
const OPEN_VOLUMES: NonZeroUsize = NonZeroUsize::new(64).expect("it isn't zero");

/// The chunks that clients have written and read.
pub(crate) static WRITES: Calls = Calls::new();
pub(crate) static READS: Calls = Calls::new();
pub(crate) static WRITTEN_BYTES: Counter = Counter::new();
pub(crate) static READ_BYTES: Counter = Counter::new();
/// How long the syncs take that no write waits for, and how many have failed.
pub(crate) static SYNCS: Histogram = Histogram::new();
pub(crate) static SYNCS_FAILED: Counter = Counter::new();
/// For each volume that isn't closed yet: all that was confirmed before this is on disk.
static SYNCED: Mutex<BTreeMap<u64, Instant>> = Mutex::new(BTreeMap::new());

/// Returns how long ago the last chunk was confirmed that may not be on disk, at most.
pub(crate) fn sync_lag() -> Duration {
    let synced = SYNCED.lock().unwrap_or_else(PoisonError::into_inner);
    synced.values().map(Instant::elapsed).max().unwrap_or_default()
}

/// A volume with what it says about itself until it is closed.
type Unclosed = (Volume, Synced);

/// Notes up to when a volume is on disk, until this is dropped: once it is closed.
#[derive(Debug)]
struct Synced(u64);

impl Synced {
    /// Begins with an empty one.
    fn new() -> Self {
        static LAST: AtomicU64 = AtomicU64::new(0);
        let synced = Self(LAST.fetch_add(1, Ordering::Relaxed));
        synced.set(Instant::now());
        synced
    }

    fn set(&self, at: Instant) {
        SYNCED.lock().unwrap_or_else(PoisonError::into_inner).insert(self.0, at);
    }
}

impl Drop for Synced {
    fn drop(&mut self) {
        SYNCED.lock().unwrap_or_else(PoisonError::into_inner).remove(&self.0);
    }
}

/// Returns how a call counts that ends like this.
pub(crate) fn verdict<T>(result: &Result<T, Status>) -> Verdict {
    match result.as_ref().map_err(Status::code) {
        Ok(_) => Verdict::Done,
        Err(Code::InvalidArgument | Code::OutOfRange | Code::NotFound | Code::FailedPrecondition) => {
            Verdict::Refused
        }
        Err(_) => Verdict::Failed,
    }
}

/// What the calls on a slot share.
#[derive(Debug)]
pub(crate) struct DataSlot {
    reader: Rc<SlotReader>,
    writer: Rc<SlotWriter>,
    /// For small chunks, and for the others.
    rooms: [Rc<Room>; 2],
    /// What the streams of small requests share.
    exchanges: Rc<Exchanges>,
    stop: RefCell<Option<oneshot::Sender<()>>>,
    /// Is done once the slot stops.
    stopped: Shared<oneshot::Receiver<()>>,
}

impl DataSlot {
    /// Starts what a slot does all the time. `sync` says whether all chunks are on disk before
    /// they are confirmed, and not only those that ask for it. The chunks that are not
    /// confirmed have up to `max_waiting` bytes.
    pub(crate) fn new(
        slot: &SlotContext,
        node: UnboundedSender<VolumeRequest>,
        sync: bool,
        max_waiting: u64,
    ) -> Self {
        let (closer, volumes) = mpsc::unbounded();
        // Closes the volumes that get no more chunks, while the others go on
        let close = volumes.for_each_concurrent(None, async |(volume, _synced): Unclosed| {
            let id = volume.id();
            match volume.close().await {
                // Whoever wrote to it knows why
                Ok(()) | Err(Error::NotWritable { .. }) => {}
                // It stays without an end, so that others know that something may be missing
                Err(error) => {
                    SYNCS_FAILED.add(1);
                    tracing::error!(volume = %id, %error, "the disk may have lost chunks of the volume");
                }
            }
        });
        let confirmed = Rc::<Cell<Option<Instant>>>::default();
        let writer = Rc::new(SlotWriter {
            node,
            sync,
            confirmed: confirmed.clone(),
            volume: RefCell::default(),
            opening: Default::default(),
            shelves: RefCell::default(),
            gone: RefCell::default(),
            closed: RefCell::default(),
            closer: RefCell::new(Some((closer, compio::runtime::spawn(close)))),
        });

        // The volume is closed when it is old, also if no more chunks come. Those that are being
        // written to it still finish, and later ones get the next volume.
        let old = writer.clone();
        slot.spawn::<_, Infallible>(async move {
            loop {
                sleep(LOOK_EVERY).await;
                old.volume.borrow_mut().take_if(|open| {
                    if open.volume().len() == open.empty_len {
                        return false;
                    }
                    // Looking from time to time also counts those whose writers have given up
                    let since = open.has_chunks_since.get().unwrap_or_else(Instant::now);
                    open.has_chunks_since.set(Some(since));
                    since.elapsed() >= MAX_AGE
                });
            }
        });

        // What was written is put on disk from time to time, so that only the last seconds can
        // be lost with the power. No write waits for it.
        let flushed = writer.clone();
        slot.spawn::<_, Infallible>(async move {
            loop {
                sleep(FLUSH_EVERY).await;
                let since = Instant::now();
                // One that is full or old by then is synced as it is closed
                let open = flushed.volume.borrow().clone();
                let Some(open) = open else { continue };
                let synced = open.volume().flush().await;
                SYNCS.add(since.elapsed());
                // What a failed one has lost isn't behind any more: it is counted as such
                open.synced().set(since);
                if let Err(error) = synced {
                    SYNCS_FAILED.add(1);
                    let reason = error.to_string();
                    flushed.give_up(&open, "the disk may have lost chunks of the volume", &reason);
                }
            }
        });

        // The space of a deleted volume is free only once nobody has it open any more
        let reader = Rc::new(SlotReader::new());
        let read = reader.clone();
        slot.spawn::<_, Infallible>(async move {
            loop {
                sleep(LOOK_EVERY).await;
                read.close_deleted();
            }
        });

        let (stop, stopped) = oneshot::channel();
        let small = max_waiting / SMALL_SHARE;
        let rooms = [small, max_waiting - small].map(|limit| Room::new(limit, Rc::clone(&confirmed)));
        let (stop, stopped) = (RefCell::new(Some(stop)), stopped.shared());
        let exchanges = Exchanges::new(writer.clone(), reader.clone(), max_waiting / EXCHANGE_SHARE);
        Self { reader, writer, rooms, exchanges: Rc::new(exchanges), stop, stopped }
    }
}

/// The shelves that a node has now.
#[derive(Clone, Debug)]
pub(crate) struct NodeShelves {
    pub(crate) all: Vec<Shelf>,
    /// The disks of those that get no new data.
    pub(crate) closed: HashSet<Uuid>,
}

impl Mailbox for DataSlot {
    type Message = NodeShelves;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: NodeShelves) {
        let NodeShelves { all: shelves, closed } = shelves;
        // Nothing more is written to the shelves that the node had, unless they are among these
        let disks: HashSet<_> = shelves.iter().map(|shelf| shelf.info().uuid).collect();
        let mut gone = self.writer.gone.borrow_mut();
        gone.extend(self.writer.shelves.replace(disks.clone()));
        gone.retain(|shelf| !disks.contains(shelf));
        let is_over = |open: &mut Rc<OpenVolume>| gone.contains(&open.shelf) || closed.contains(&open.shelf);
        self.writer.volume.borrow_mut().take_if(is_over);
        self.writer.closed.replace(closed);
        drop(gone);
        self.reader.set_shelves(shelves);
    }

    /// Streams of writes never end by themselves.
    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        self.stop.take();
    }

    /// Closes all volumes, once nobody writes any more.
    async fn stop(&self, _slot: &SlotContext<Self>) {
        for opening in &self.writer.opening {
            let opening = opening.borrow().clone();
            if let Some(opening) = opening {
                // If it fails, there is nothing to close
                let _ = opening.await;
            }
        }
        self.writer.volume.take();
        let closer = self.writer.closer.take();
        if let Some((volumes, task)) = closer {
            // The task ends once all are closed, also those that somebody still uses
            drop(volumes);
            // It can only be cancelled with the slot
            let _ = task.await;
        }
    }
}

/// What a slot does for the clients that are connected to it.
#[derive(Debug)]
pub(crate) struct Service {
    pub(crate) slot: SlotContext<DataSlot>,
}

impl Ouroblob for Service {
    type WriteStream = LocalBoxStream<'static, Result<WriteAck, Status>>;

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Self::WriteStream>, Status> {
        let slot = self.slot.local();
        let writer = slot.writer.clone();
        // What is said about chunks before they come, next to the acks
        let (signs, others) = mpsc::unbounded();
        // They end with the stream, or with an error once the slot stops
        let state = Some((request.into_inner(), slot.stopped.clone(), slot.rooms.clone(), signs));
        let chunks = stream::unfold(state, async |state| {
            let (mut chunks, mut stopped, rooms, signs) = state?;
            let next = async {
                let mut place = None;
                loop {
                    let next = match place {
                        None => chunks.next().await,
                        // Others wait for the room that this one has
                        Some(_) => match select(chunks.next(), pin!(sleep(GO_FOR))).await {
                            Either::Left((next, _)) => next,
                            Either::Right(_) => return Some(Err(Status::aborted("the chunk has not come"))),
                        },
                    };
                    let chunk = match next? {
                        Ok(chunk) => chunk,
                        Err(status) => return Some(Err(status)),
                    };
                    if chunk.announced == 0 {
                        // The smallest come without a word, and always have room. They count for
                        // nothing, or else those that are announced might never get their turn
                        let length = chunk.data.len() as u64;
                        let is_small = length <= SMALL_CHUNK as u64;
                        let take = || rooms[usize::from(!is_small)].take(if is_small { 0 } else { length });
                        let is_announced = place.is_some();
                        let place = place.unwrap_or_else(take);
                        if is_announced && length > place.bytes {
                            return Some(Err(Status::invalid_argument("it is larger than announced")));
                        }
                        return Some(Ok((chunk, place)));
                    }
                    // The client has given up the one before, and must not wait for its room
                    drop(place.take());
                    let room = &rooms[usize::from(chunk.announced > SMALL_CHUNK as u64)];
                    let mut turn = room.enter(chunk.announced.min(MAX_CHUNK as u64));
                    let mut found = (&mut turn).now_or_never();
                    for _ in 0..SIGNS {
                        if found.is_some() {
                            break;
                        }
                        // If the disk hangs, it says nothing, so that the client can give up
                        if room.confirmed.get().is_some_and(|last| last.elapsed() < HANGS) {
                            let _ = signs.unbounded_send(Ok(WriteAck::default()));
                        }
                        found = match select(&mut turn, pin!(sleep(SIGN_EVERY))).await {
                            Either::Left((place, _)) => Some(place),
                            Either::Right(_) => None,
                        };
                    }
                    place = found.map(|place| place.expect("the slot is there"));
                    if place.is_none() {
                        return Some(Err(Status::aborted("the node has too much to do")));
                    }
                    let _ = signs.unbounded_send(Ok(WriteAck { offset: None, go: true }));
                }
            };
            let next = match select(&mut stopped, pin!(next)).await {
                Either::Left(_) => Some(Err(stopping())),
                Either::Right((next, _)) => next,
            }?;
            let is_over = next.is_err();
            Some((next, (!is_over).then_some((chunks, stopped, rooms, signs))))
        });
        let acks = chunks.map(move |chunk| {
            let writer = writer.clone();
            async move {
                let (chunk, _place) = chunk?;
                let offset = writer.answer(chunk).await?;
                Ok(WriteAck { offset: Some(offset), go: false })
            }
        });
        Ok(Response::new(stream::select(acks.buffered(CHUNKS), others).boxed_local()))
    }

    type ReadStream = LocalBoxStream<'static, Result<ReadResponse, Status>>;

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let mut data = self.slot.local().reader.answer(request.into_inner()).await?;
        let pieces = iter::from_fn(move || {
            let piece = data.split_to(data.len().min(PIECE));
            (!piece.is_empty()).then(|| Ok(ReadResponse { crc32c: crc32c(&piece), data: piece }))
        });
        Ok(Response::new(stream::iter(pieces).boxed_local()))
    }

    type ExchangeStream = LocalBoxStream<'static, Result<Responses, Status>>;

    async fn exchange(
        &self,
        request: Request<Streaming<Requests>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        let slot = self.slot.local();
        let answers = Exchange::new(request.into_inner(), slot.exchanges.clone(), slot.stopped.clone());
        Ok(Response::new(answers.boxed_local()))
    }
}

/// The memory for chunks that aren't confirmed yet. Those that are announced get it in
/// their order. Small ones have one for themselves.
#[derive(Debug)]
struct Room {
    limit: u64,
    used: Cell<u64>,
    queue: RefCell<VecDeque<(u64, oneshot::Sender<Place>)>>,
    /// When a chunk was confirmed last, in either room of the slot.
    confirmed: Rc<Cell<Option<Instant>>>,
}

/// Room for a chunk, until this is dropped.
#[derive(Debug)]
struct Place {
    room: Rc<Room>,
    bytes: u64,
}

impl Room {
    fn new(limit: u64, confirmed: Rc<Cell<Option<Instant>>>) -> Rc<Self> {
        Rc::new(Self { limit, used: Cell::default(), queue: RefCell::default(), confirmed })
    }

    /// Takes so many bytes in any case.
    fn take(self: &Rc<Self>, bytes: u64) -> Place {
        self.used.update(|used| used + bytes);
        Place { room: self.clone(), bytes }
    }

    /// Takes so many bytes once it is their turn, unless nobody waits for that any more.
    fn enter(self: &Rc<Self>, bytes: u64) -> oneshot::Receiver<Place> {
        let (sender, place) = oneshot::channel();
        self.queue.borrow_mut().push_back((bytes, sender));
        self.let_in();
        place
    }

    fn let_in(self: &Rc<Self>) {
        loop {
            let next = {
                let mut queue = self.queue.borrow_mut();
                queue.retain(|(_, sender)| !sender.is_canceled());
                let has_room = |(bytes, _): &mut (u64, _)| {
                    self.used.get() == 0 || self.used.get() + *bytes <= self.limit
                };
                queue.pop_front_if(has_room)
            };
            let Some((bytes, sender)) = next else { return };
            let _ = sender.send(self.take(bytes));
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.room.used.update(|used| used - self.bytes);
        self.room.let_in();
    }
}

/// Writes the chunks of all streams of a slot to one volume, and gets the next one
/// before it is full.
#[derive(Debug)]
pub(crate) struct SlotWriter {
    node: UnboundedSender<VolumeRequest>,
    sync: bool,
    /// When a chunk was confirmed last.
    confirmed: Rc<Cell<Option<Instant>>>,
    /// The volume that chunks go to. Nothing here is borrowed across an await.
    volume: RefCell<Option<Rc<OpenVolume>>>,
    /// Tells when the next volume is there, while it is being opened: one for users, and one
    /// that may take from what they leave free.
    opening: [RefCell<Option<Opening>>; 2],
    /// The disks of the shelves that the node has. Their ids can come back with others if
    /// the cluster has lost its data.
    shelves: RefCell<HashSet<Uuid>>,
    /// Those that it had, and has let go of.
    gone: RefCell<HashSet<Uuid>>,
    /// Those of them that get no new data.
    closed: RefCell<HashSet<Uuid>>,
    /// Where volumes go to be closed, and the task that does it. None once the slot stops.
    closer: RefCell<Option<(UnboundedSender<Unclosed>, JoinHandle<()>)>>,
}

type Opening = Shared<oneshot::Receiver<Result<(), Status>>>;

impl SlotWriter {
    /// Writes a chunk for a client, and counts it.
    pub(crate) async fn answer(
        self: &Rc<Self>,
        chunk: WriteRequest,
    ) -> Result<ouroblob_proto::Offset, Status> {
        let (since, bytes) = (Instant::now(), chunk.data.len() as u64);
        let written = self.write(chunk).await;
        WRITES.add(since, verdict(&written));
        let Offset { shelf, volume, position } = written?;
        WRITTEN_BYTES.add(bytes);
        self.confirmed.set(Some(Instant::now()));
        Ok(ouroblob_proto::Offset { shelf: shelf.get(), volume: volume.get(), position })
    }

    /// Takes a volume away that has failed. Only the first who finds out tells it.
    fn give_up(&self, volume: &Rc<OpenVolume>, what: &str, reason: &str) {
        if self.volume.borrow_mut().take_if(|current| Rc::ptr_eq(current, volume)).is_some() {
            tracing::error!(error = reason, "{what}");
        }
    }

    /// Writes a chunk. The system has it when this returns, and it is on disk if it should
    /// be. If the volume fails, it goes to another one.
    async fn write(self: &Rc<Self>, mut chunk: WriteRequest) -> Result<Offset, Status> {
        chunk.sync |= self.sync;
        let bytes = (chunk.data.len() + chunk.owner.len()) as u64;
        let mut failures = 0;
        loop {
            let has_room = |open: &&Rc<OpenVolume>| open.volume().len() + open.waiting.get() + bytes <= FULL;
            let may_use = |open: &&Rc<OpenVolume>| !open.is_reserve || chunk.frees_space;
            let open = self.volume.borrow().as_ref().filter(has_room).filter(may_use).cloned();
            let Some(open) = open else {
                self.open_next(chunk.frees_space).await.map_err(|_| stopping())??;
                continue;
            };
            if open.volume().len() >= NEARLY_FULL {
                // Everyone goes there once it is ready. Without it, this one goes on.
                drop(self.open_next(chunk.frees_space));
            }
            let written = {
                let _waiting = Waiting::new(&open, bytes);
                let WriteRequest { data, owner, crc32c, sync, .. } = chunk.clone();
                // One that should be on disk shares the sync with others that are written at
                // the same time
                match sync {
                    true => open.volume().write_synced(owner, data, crc32c).await,
                    false => open.volume().write(owner, data, crc32c).await,
                }
            };
            let reason = match written {
                // Nobody finds it there any more
                Ok(_) if self.gone.borrow().contains(&open.shelf) => "the shelf went away".to_owned(),
                Ok(offset) => return Ok(offset),
                Err(error @ Error::InvalidArgument { .. }) => {
                    return Err(Status::invalid_argument(error.to_string()));
                }
                Err(error) => error.to_string(),
            };
            self.give_up(&open, "can't write to the volume", &reason);
            failures += 1;
            if failures == ATTEMPTS {
                return Err(Status::unavailable(reason));
            }
        }
    }

    /// Opens the next volume, unless that goes on already. Nobody can cancel it.
    fn open_next(self: &Rc<Self>, frees_space: bool) -> Opening {
        let mut opening = self.opening[usize::from(frees_space)].borrow_mut();
        if let Some(opening) = &*opening {
            return opening.clone();
        }
        let (done, opened) = oneshot::channel();
        let writer = self.clone();
        let open = async move {
            let mut result = writer.open(frees_space).await;
            // The disk failed, so the node picks another one now if it has one
            if result.as_ref().is_err_and(|status| status.code() == Code::Unavailable) {
                result = writer.open(frees_space).await;
            }
            writer.opening[usize::from(frees_space)].take();
            let result = result.map(|volume| {
                writer.volume.replace(Some(Rc::new(volume)));
            });
            // Whoever needed it may be gone
            let _ = done.send(result);
        };
        compio::runtime::spawn(open).detach();
        opening.insert(opened.shared()).clone()
    }

    async fn open(&self, frees_space: bool) -> Result<OpenVolume, Status> {
        let (sender, answer) = oneshot::channel();
        let request = VolumeRequest { frees_space, answer: sender };
        self.node.unbounded_send(request).map_err(|_| stopping())?;
        let reservation = answer.await.map_err(|_| stopping())?;
        let (reservation, is_reserve) =
            reservation.map_err(|error| Status::resource_exhausted(error.to_string()))?;
        let (id, shelf) = (reservation.shelf().info().id, reservation.shelf().info().uuid);
        let volume = reservation.volume_create().await.map_err(|error| {
            tracing::error!(%error, "can't create a volume");
            Status::unavailable(error.to_string())
        })?;
        if self.gone.borrow().contains(&shelf) || self.closed.borrow().contains(&shelf) {
            return Err(Status::unavailable(format!("shelf {id} went away")));
        }
        let closer = self.closer.borrow().as_ref().map(|(volumes, _)| volumes.clone());
        Ok(OpenVolume {
            shelf,
            is_reserve,
            empty_len: volume.len(),
            volume: Some((volume, Synced::new())),
            closer: closer.ok_or_else(stopping)?,
            waiting: Cell::default(),
            has_chunks_since: Cell::default(),
        })
    }
}

/// A volume that takes the chunks of a slot. It is closed once nobody uses it any more.
#[derive(Debug)]
struct OpenVolume {
    /// The UUID of its shelf.
    shelf: Uuid,
    /// Whether it takes from what users leave free, so that they can't write to it.
    is_reserve: bool,
    /// It is there until this is dropped.
    volume: Option<Unclosed>,
    /// Where it goes then.
    closer: UnboundedSender<Unclosed>,
    /// The bytes of the chunks that are not confirmed yet.
    waiting: Cell<u64>,
    /// Its length without any chunk.
    empty_len: u64,
    /// When it was first seen with chunks.
    has_chunks_since: Cell<Option<Instant>>,
}

impl OpenVolume {
    fn volume(&self) -> &Volume {
        &self.volume.as_ref().expect("only the drop takes it").0
    }

    fn synced(&self) -> &Synced {
        &self.volume.as_ref().expect("only the drop takes it").1
    }
}

impl Drop for OpenVolume {
    fn drop(&mut self) {
        if let Some(volume) = self.volume.take() {
            // The closer goes away only with the slot
            let _ = self.closer.unbounded_send(volume);
        }
    }
}

/// Counts a chunk as waiting until it is dropped, also if nobody waits for it any
/// more.
struct Waiting<'a> {
    volume: &'a OpenVolume,
    bytes: u64,
}

impl<'a> Waiting<'a> {
    fn new(volume: &'a OpenVolume, bytes: u64) -> Self {
        volume.waiting.update(|waiting| waiting + bytes);
        Self { volume, bytes }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.volume.waiting.update(|waiting| waiting - self.bytes);
    }
}

/// Reads the chunks of all shelves of the node, for the calls on one slot.
#[derive(Debug)]
pub(crate) struct SlotReader {
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
    /// By the UUID of their shelf: another one can have its id if the cluster has lost its
    /// data.
    volumes: RefCell<LruCache<(Uuid, VolumeId), Rc<Volume>>>,
}

impl SlotReader {
    fn new() -> Self {
        Self { shelves: RefCell::default(), volumes: LruCache::new(OPEN_VOLUMES).into() }
    }

    /// Uses these shelves from now on, and lets go of all others.
    fn set_shelves(&self, shelves: Vec<Shelf>) {
        let shelves: HashMap<_, _> = shelves.into_iter().map(|shelf| (shelf.info().id, shelf)).collect();
        let mut volumes = self.volumes.borrow_mut();
        let is_gone = |uuid: Uuid| shelves.values().all(|shelf: &Shelf| shelf.info().uuid != uuid);
        let gone = volumes.iter().map(|(key, _)| *key).filter(|(uuid, _)| is_gone(*uuid));
        for key in gone.collect::<Vec<_>>() {
            volumes.pop(&key);
        }
        self.shelves.replace(shelves);
    }

    /// Lets go of the volumes that their shelves don't have any more.
    fn close_deleted(&self) {
        let shelves = self.shelves.borrow();
        let ids = shelves
            .values()
            .map(|shelf| (shelf.info().uuid, shelf.volume_ids().into_iter().collect::<HashSet<_>>()));
        let ids: HashMap<_, _> = ids.collect();
        let mut volumes = self.volumes.borrow_mut();
        let is_gone = |(uuid, id): &(Uuid, VolumeId)| ids.get(uuid).is_none_or(|ids| !ids.contains(id));
        let gone: Vec<_> = volumes.iter().map(|(key, _)| *key).filter(is_gone).collect();
        for key in gone {
            volumes.pop(&key);
        }
    }

    /// Reads what a client asks for, and counts it.
    pub(crate) async fn answer(&self, request: ReadRequest) -> Result<Bytes, Status> {
        let ReadRequest { offset, start, length, crc32c: crc } = request;
        let offset = offset.ok_or_else(|| Status::invalid_argument("the offset is missing"))?;
        let offset = Offset {
            shelf: ShelfId::new(offset.shelf),
            volume: VolumeId::new(offset.volume),
            position: offset.position,
        };
        let since = Instant::now();
        let read = self.read(offset, crc, start, length).await;
        READS.add(since, verdict(&read));
        let data = read?;
        READ_BYTES.add(data.len() as u64);
        Ok(data)
    }

    /// Reads `length` bytes of a chunk from `start` on, or all up to its end if that is
    /// 0. The chunk must have this CRC: after a disk was copied or put back, another one
    /// can be there.
    async fn read(&self, offset: Offset, crc: u32, start: u64, length: u64) -> Result<Bytes, Status> {
        let volume = {
            let Offset { shelf: id, volume, .. } = offset;
            let shelf = self.shelves.borrow().get(&id).cloned();
            let shelf = shelf
                .ok_or_else(|| Status::failed_precondition(format!("shelf {id} is not on this node")))?;
            let uuid = shelf.info().uuid;
            let open = self.volumes.borrow_mut().get(&(uuid, volume)).cloned();
            match open {
                Some(open) => open,
                None => {
                    let open = shelf.volume_open(volume).await.map_err(|error| read_status(&error))?;
                    let open = Rc::new(open);
                    // The node may have let go of the shelf in the meantime
                    if self.shelves.borrow().get(&id).is_some_and(|shelf| shelf.info().uuid == uuid) {
                        self.volumes.borrow_mut().put((uuid, volume), open.clone());
                    }
                    open
                }
            }
        };
        let outside = || Status::out_of_range("the range is not in the chunk");
        if length > 0 {
            let end = start.checked_add(length).ok_or_else(outside)?;
            let read = volume.read_expected(offset, crc, Some(start..end)).await;
            return read.map_err(|error| read_status(&error));
        }
        // Only the chunk itself says where it ends
        let mut data = volume.read_expected(offset, crc, None).await.map_err(|error| read_status(&error))?;
        let start = usize::try_from(start).ok().filter(|start| *start <= data.len()).ok_or_else(outside)?;
        Ok(data.split_off(start))
    }
}

/// What a client is told when the node goes away.
pub(crate) fn stopping() -> Status {
    Status::unavailable("the node stops")
}

/// What a client is told when a read fails.
fn read_status(error: &Error) -> Status {
    let reason = error.to_string();
    match error {
        Error::NoVolume { .. } | Error::NoChunk { .. } | Error::OtherChunk { .. } => {
            Status::not_found(reason)
        }
        Error::Damaged { .. } | Error::Invalid { .. } => Status::data_loss(reason),
        // It is no damage: whoever repairs something must leave it alone
        Error::Newer { .. } => Status::unimplemented(reason),
        // The offset is of this volume, so only the range can be wrong
        Error::InvalidArgument { .. } => Status::out_of_range(reason),
        _ => Status::unavailable(reason),
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/slot.rs"]
mod tests;
