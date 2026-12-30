use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Shelf;

use crate::slot_reader::SlotReader;

/// What the calls on a slot share.
#[derive(Debug)]
pub(crate) struct DataSlot {
    pub(crate) reader: SlotReader,
}

impl DataSlot {
    pub(crate) fn new() -> Self {
        Self { reader: SlotReader::new() }
    }
}

impl Mailbox for DataSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        self.reader.set_shelves(shelves);
    }
}
