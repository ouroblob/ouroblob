use std::cell::RefCell;
use std::collections::HashMap;

use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::future::FutureExt;
use grpc_compio::Status;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::ShelfId;

use crate::slot::Stopped;
use crate::slot_writer::stopping;

/// Asks the node for a shelf that gets a whole volume.
#[derive(Debug)]
pub(crate) struct PlaceRequest {
    /// About how large it will be.
    pub(crate) len: u64,
    /// The shelves that must not have it.
    pub(crate) avoid: Vec<ShelfId>,
    /// Where the answer goes.
    pub(crate) answer: oneshot::Sender<Result<Reservation, ouroblob_node::Error>>,
}

/// What the calls of other nodes share.
#[derive(Debug)]
pub(crate) struct ReplicaSlot {
    node: UnboundedSender<PlaceRequest>,
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
    stop: RefCell<Option<oneshot::Sender<()>>>,
    stopped: Stopped,
}

impl ReplicaSlot {
    pub(crate) fn new(node: UnboundedSender<PlaceRequest>) -> Self {
        let (stop, stopped) = oneshot::channel();
        Self { node, shelves: RefCell::default(), stop: RefCell::new(Some(stop)), stopped: stopped.shared() }
    }

    #[expect(dead_code, reason = "the next patch uses it")]
    /// Is done once the slot stops.
    pub(crate) fn stopped(&self) -> Stopped {
        self.stopped.clone()
    }

    /// Returns a shelf, if the node has it now.
    pub(crate) fn find(&self, id: ShelfId) -> Option<Shelf> {
        self.shelves.borrow().get(&id).cloned()
    }

    /// Returns a shelf that a caller has asked for.
    pub(crate) fn shelf(&self, id: ShelfId) -> Result<Shelf, Status> {
        self.find(id).ok_or_else(|| Status::failed_precondition(format!("shelf {id} is not on this node")))
    }

    #[expect(dead_code, reason = "the next patch uses it")]
    /// Finds a shelf for a whole volume.
    pub(crate) async fn place(&self, len: u64, avoid: Vec<ShelfId>) -> Result<Reservation, Status> {
        let (answer, answered) = oneshot::channel();
        self.node.unbounded_send(PlaceRequest { len, avoid, answer }).map_err(|_| stopping())?;
        let place = answered.await.map_err(|_| stopping())?;
        place.map_err(|error| Status::resource_exhausted(error.to_string()))
    }
}

impl Mailbox for ReplicaSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        self.shelves.replace(shelves.into_iter().map(|shelf| (shelf.info().id, shelf)).collect());
    }

    /// Whoever writes a volume may take long.
    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        self.stop.take();
    }
}
