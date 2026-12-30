use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::Status;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Shelf;
use ouroblob_types::ShelfId;

/// What the calls of other nodes share.
#[derive(Debug, Default)]
pub(crate) struct ReplicaSlot {
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
}

impl ReplicaSlot {
    #[expect(dead_code, reason = "the next patch uses it")]
    /// Returns a shelf that a caller has asked for.
    pub(crate) fn shelf(&self, id: ShelfId) -> Result<Shelf, Status> {
        let shelf = self.shelves.borrow().get(&id).cloned();
        shelf.ok_or_else(|| Status::failed_precondition(format!("shelf {id} is not on this node")))
    }
}

impl Mailbox for ReplicaSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        self.shelves.replace(shelves.into_iter().map(|shelf| (shelf.info().id, shelf)).collect());
    }
}
