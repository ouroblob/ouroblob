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
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;

/// Asks the node for a volume, and is where the answer goes.
pub(crate) type VolumeRequest = oneshot::Sender<Result<Reservation, ouroblob_node::Error>>;

/// Writes the chunks of all streams of a slot to one volume.
#[derive(Debug)]
pub(crate) struct SlotWriter {
    node: UnboundedSender<VolumeRequest>,
    /// The volume that chunks go to. Nothing here is borrowed across an await.
    volume: RefCell<Option<Rc<Volume>>>,
    /// Tells when the volume is there, while it is being opened.
    opening: RefCell<Option<Opening>>,
}

type Opening = Shared<oneshot::Receiver<Result<(), Status>>>;

impl SlotWriter {
    pub(crate) fn new(node: UnboundedSender<VolumeRequest>) -> Rc<Self> {
        Rc::new(Self { node, volume: RefCell::default(), opening: RefCell::default() })
    }

    /// Writes a chunk. It is on disk when this returns.
    pub(crate) async fn write(self: &Rc<Self>, chunk: WriteRequest) -> Result<Offset, Status> {
        let volume = self.volume().await?;
        let written = async {
            let offset = volume.write(chunk.owner, chunk.data, chunk.crc32c).await?;
            // Those that are written at the same time share it
            volume.sync().await?;
            Ok(offset)
        };
        let error = match written.await {
            Ok(offset) => return Ok(offset),
            Err(error @ Error::InvalidArgument { .. }) => {
                return Err(Status::invalid_argument(error.to_string()));
            }
            Err(error) => error,
        };
        // It takes no more chunks
        self.volume.borrow_mut().take_if(|current| Rc::ptr_eq(current, &volume));
        Err(Status::unavailable(error.to_string()))
    }

    /// Returns the volume that chunks go to.
    async fn volume(self: &Rc<Self>) -> Result<Rc<Volume>, Status> {
        loop {
            if let Some(volume) = &*self.volume.borrow() {
                return Ok(volume.clone());
            }
            self.open_shared().await.map_err(|_| stopping())??;
        }
    }

    /// Opens a volume, unless that goes on already. Nobody can cancel it.
    fn open_shared(self: &Rc<Self>) -> Opening {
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

    async fn open(&self) -> Result<Volume, Status> {
        let (request, answer) = oneshot::channel();
        self.node.unbounded_send(request).map_err(|_| stopping())?;
        let reservation = answer.await.map_err(|_| stopping())?;
        let reservation = reservation.map_err(|error| Status::resource_exhausted(error.to_string()))?;
        let volume = reservation.volume_create().await;
        volume.map_err(|error| Status::unavailable(error.to_string()))
    }
}

/// What a client is told when the node goes away.
fn stopping() -> Status {
    Status::unavailable("the node stops")
}
