use std::cell::RefCell;
use std::collections::HashMap;

use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Shelf;
use ouroblob_types::ShelfId;

/// What the calls on a slot share.
#[derive(Debug, Default)]
pub(crate) struct DataSlot {
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
}

impl Mailbox for DataSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        let shelves = shelves.into_iter().map(|shelf| (shelf.info().id, shelf));
        self.shelves.replace(shelves.collect());
    }
}
