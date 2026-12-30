use std::cell::RefCell;
use std::collections::HashSet;
use std::convert::Infallible;
use std::rc::Rc;
use std::time::Duration;

use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::future::FutureExt;
use futures_util::future::Shared;
use grpc_compio::Code;
use grpc_compio::Status;
use ouroblob_proto::WriteRequest;
use ouroblob_shelf::Error;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;

use crate::closer::Closer;
use crate::open_volume::OpenVolume;

/// Asks the node for a volume, and is where the answer goes.
pub(crate) type VolumeRequest = oneshot::Sender<Result<Reservation, ouroblob_node::Error>>;

/// How many volumes may fail a chunk before its client is told.
const ATTEMPTS: u32 = 2;
/// How long to wait between two syncs of what was confirmed without one. The system alone
/// promises no end.
const FLUSH_EVERY: Duration = Duration::from_secs(5);
/// How often to look whether the volume is old.
const LOOK_EVERY: Duration = Duration::from_secs(60);

/// Writes the chunks of all streams of a slot to one volume, and gets the next one
/// before it is full.
#[derive(Debug)]
pub(crate) struct SlotWriter {
    node: UnboundedSender<VolumeRequest>,
    /// Whether all chunks are on disk before they are confirmed, and not only those that ask
    /// for it.
    sync: bool,
    /// The volume that chunks go to. Nothing here is borrowed across an await.
    volume: RefCell<Option<Rc<OpenVolume>>>,
    /// Tells when the next volume is there, while it is being opened.
    opening: RefCell<Option<Opening>>,
    /// The disks of the shelves that the node has. Their ids can come back with others if
    /// the cluster has lost its data.
    shelves: RefCell<HashSet<Uuid>>,
    /// Those that it had, and has let go of.
    gone: RefCell<HashSet<Uuid>>,
    /// None once the slot stops.
    closer: RefCell<Option<Closer>>,
}

type Opening = Shared<oneshot::Receiver<Result<(), Status>>>;

impl SlotWriter {
    pub(crate) fn new(node: UnboundedSender<VolumeRequest>, sync: bool) -> Rc<Self> {
        Rc::new(Self {
            node,
            sync,
            volume: RefCell::default(),
            opening: RefCell::default(),
            shelves: RefCell::default(),
            gone: RefCell::default(),
            closer: RefCell::new(Some(Closer::new())),
        })
    }

    /// Writes nothing more to the shelves that the node had, unless they are among these.
    pub(crate) fn set_shelves(&self, shelves: &[Shelf]) {
        let shelves: HashSet<_> = shelves.iter().map(|shelf| shelf.info().uuid).collect();
        let mut gone = self.gone.borrow_mut();
        gone.extend(self.shelves.replace(shelves.clone()));
        gone.retain(|shelf| !shelves.contains(shelf));
        self.volume.borrow_mut().take_if(|volume| gone.contains(&volume.shelf()));
    }

    /// Closes the volume when it is old, also if no more chunks come. Those that are being
    /// written to it still finish, and later ones get the next volume. Never ends.
    pub(crate) async fn close_old(self: Rc<Self>) -> Result<(), Infallible> {
        loop {
            compio::time::sleep(LOOK_EVERY).await;
            self.volume.borrow_mut().take_if(|volume| volume.is_old());
        }
    }

    /// Puts what was written on disk from time to time, so that only the last seconds can be
    /// lost with the power. Never ends.
    pub(crate) async fn flush(self: Rc<Self>) -> Result<(), Infallible> {
        loop {
            compio::time::sleep(FLUSH_EVERY).await;
            // One that is full or old by then is synced as it is closed
            let volume = self.volume.borrow().clone();
            if let Some(volume) = volume
                && let Err(error) = volume.flush().await
            {
                self.give_up(&volume, "the disk may have lost chunks of the volume", &error.to_string());
            }
        }
    }

    /// Takes a volume away that has failed. Only the first who finds out tells it.
    fn give_up(&self, volume: &Rc<OpenVolume>, what: &str, reason: &str) {
        if self.volume.borrow_mut().take_if(|current| Rc::ptr_eq(current, volume)).is_some() {
            tracing::error!(error = reason, "{what}");
        }
    }

    /// Closes all volumes, once nobody writes any more.
    pub(crate) async fn close(&self) {
        let opening = self.opening.borrow().clone();
        if let Some(opening) = opening {
            // If it fails, there is nothing to close
            let _ = opening.await;
        }
        self.volume.take();
        let closer = self.closer.take();
        if let Some(closer) = closer {
            closer.finish().await;
        }
    }

    /// Writes a chunk. The system has it when this returns, and it is on disk if it should
    /// be. If the volume fails, it goes to another one.
    pub(crate) async fn write(self: &Rc<Self>, mut chunk: WriteRequest) -> Result<Offset, Status> {
        chunk.sync |= self.sync;
        let mut failures = 0;
        loop {
            let volume = self.volume_for(&chunk).await?;
            let reason = match volume.write(chunk.clone()).await {
                // Nobody finds it there any more
                Ok(_) if self.gone.borrow().contains(&volume.shelf()) => "the shelf went away".to_owned(),
                Ok(offset) => return Ok(offset),
                Err(error @ Error::InvalidArgument { .. }) => {
                    return Err(Status::invalid_argument(error.to_string()));
                }
                Err(error) => error.to_string(),
            };
            self.give_up(&volume, "can't write to the volume", &reason);
            failures += 1;
            if failures == ATTEMPTS {
                return Err(Status::unavailable(reason));
            }
        }
    }

    /// Returns a volume that has room for a chunk.
    async fn volume_for(self: &Rc<Self>, chunk: &WriteRequest) -> Result<Rc<OpenVolume>, Status> {
        loop {
            if let Some(volume) = self.volume.borrow().as_ref().filter(|volume| volume.has_room(chunk)) {
                if volume.is_nearly_full() {
                    // Everyone goes there once it is ready. Without it, this one goes on.
                    drop(self.open_next());
                }
                return Ok(volume.clone());
            }
            self.open_next().await.map_err(|_| stopping())??;
        }
    }

    /// Opens the next volume, unless that goes on already. Nobody can cancel it.
    fn open_next(self: &Rc<Self>) -> Opening {
        let mut opening = self.opening.borrow_mut();
        if let Some(opening) = &*opening {
            return opening.clone();
        }
        let (done, opened) = oneshot::channel();
        let writer = self.clone();
        let open = async move {
            let result = writer.open().await;
            writer.opening.take();
            let result = result.map(|volume| {
                writer.volume.replace(Some(Rc::new(volume)));
            });
            // Whoever needed it may be gone
            let _ = done.send(result);
        };
        compio::runtime::spawn(open).detach();
        opening.insert(opened.shared()).clone()
    }

    async fn open(&self) -> Result<OpenVolume, Status> {
        let opened = self.open_once().await;
        match &opened {
            // The disk failed, so the node picks another one now if it has one
            Err(status) if status.code() == Code::Unavailable => self.open_once().await,
            _ => opened,
        }
    }

    async fn open_once(&self) -> Result<OpenVolume, Status> {
        let (request, answer) = oneshot::channel();
        self.node.unbounded_send(request).map_err(|_| stopping())?;
        let reservation = answer.await.map_err(|_| stopping())?;
        let reservation = reservation.map_err(|error| Status::resource_exhausted(error.to_string()))?;
        let (shelf, uuid) = (reservation.shelf().info().id, reservation.shelf().info().uuid);
        let volume = reservation.volume_create().await.map_err(|error| {
            tracing::error!(%error, "can't create a volume");
            Status::unavailable(error.to_string())
        })?;
        if self.gone.borrow().contains(&uuid) {
            return Err(Status::unavailable(format!("shelf {shelf} went away")));
        }
        let volumes = self.closer.borrow().as_ref().map(Closer::volumes);
        Ok(OpenVolume::new(uuid, volume, volumes.ok_or_else(stopping)?))
    }
}

/// What a client is told when the node goes away.
pub(crate) fn stopping() -> Status {
    Status::unavailable("the node stops")
}
