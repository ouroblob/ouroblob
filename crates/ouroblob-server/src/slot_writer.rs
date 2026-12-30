use std::cell::RefCell;
use std::rc::Rc;

use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::future::FutureExt;
use futures_util::future::Shared;
use grpc_compio::Status;
use ouroblob_proto::WriteRequest;
use ouroblob_shelf::Error;
use ouroblob_shelf::Reservation;
use ouroblob_types::Offset;

use crate::closer::Closer;
use crate::open_volume::OpenVolume;

/// Asks the node for a volume, and is where the answer goes.
pub(crate) type VolumeRequest = oneshot::Sender<Result<Reservation, ouroblob_node::Error>>;

/// How many volumes may fail before a client is told. The node picks another disk for the
/// next one, if there is one that works.
const ATTEMPTS: u32 = 2;

/// Writes the chunks of all streams of a slot to one volume, and gets the next one
/// before it is full.
#[derive(Debug)]
pub(crate) struct SlotWriter {
    node: UnboundedSender<VolumeRequest>,
    /// The volume that chunks go to. Nothing here is borrowed across an await.
    volume: RefCell<Option<Rc<OpenVolume>>>,
    /// Tells when the next volume is there, while it is being opened.
    opening: RefCell<Option<Opening>>,
    /// None once the slot stops.
    closer: RefCell<Option<Closer>>,
}

type Opening = Shared<oneshot::Receiver<Result<(), Status>>>;

impl SlotWriter {
    pub(crate) fn new(node: UnboundedSender<VolumeRequest>) -> Rc<Self> {
        let closer = RefCell::new(Some(Closer::new()));
        Rc::new(Self { node, volume: RefCell::default(), opening: RefCell::default(), closer })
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

    /// Writes a chunk. It is on disk when this returns. If the volume fails, it goes to
    /// another one.
    pub(crate) async fn write(self: &Rc<Self>, chunk: WriteRequest) -> Result<Offset, Status> {
        let mut failures = 0;
        loop {
            let volume = self.volume_for(&chunk).await?;
            let error = match volume.write(chunk.clone()).await {
                Ok(offset) => return Ok(offset),
                Err(error @ Error::InvalidArgument { .. }) => {
                    return Err(Status::invalid_argument(error.to_string()));
                }
                Err(error) => error,
            };
            // It takes no more chunks. Only the first who finds out tells it.
            if self.volume.borrow_mut().take_if(|current| Rc::ptr_eq(current, &volume)).is_some() {
                tracing::error!(%error, "can't write to the volume");
            }
            failures += 1;
            if failures == ATTEMPTS {
                return Err(Status::unavailable(error.to_string()));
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
        let mut failures = 0;
        let volume = loop {
            let (request, answer) = oneshot::channel();
            self.node.unbounded_send(request).map_err(|_| stopping())?;
            let reservation = answer.await.map_err(|_| stopping())?;
            let reservation = reservation.map_err(|error| Status::resource_exhausted(error.to_string()))?;
            match reservation.volume_create().await {
                Ok(volume) => break volume,
                Err(error) => {
                    tracing::error!(%error, "can't create a volume");
                    failures += 1;
                    if failures == ATTEMPTS {
                        return Err(Status::unavailable(error.to_string()));
                    }
                }
            }
        };
        let volumes = self.closer.borrow().as_ref().map(Closer::volumes);
        Ok(OpenVolume::new(volume, volumes.ok_or_else(stopping)?))
    }
}

/// What a client is told when the node goes away.
fn stopping() -> Status {
    Status::unavailable("the node stops")
}
