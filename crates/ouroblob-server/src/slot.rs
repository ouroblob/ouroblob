use std::rc::Rc;

use futures_channel::mpsc::UnboundedSender;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Shelf;

use crate::slot_reader::SlotReader;
use crate::slot_writer::SlotWriter;
use crate::slot_writer::VolumeRequest;

/// What the calls on a slot share.
#[derive(Debug)]
pub(crate) struct DataSlot {
    pub(crate) reader: SlotReader,
    pub(crate) writer: Rc<SlotWriter>,
}

impl DataSlot {
    pub(crate) fn new(node: UnboundedSender<VolumeRequest>) -> Self {
        Self { reader: SlotReader::new(), writer: SlotWriter::new(node) }
    }
}

impl Mailbox for DataSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        self.writer.set_shelves(&shelves);
        self.reader.set_shelves(shelves);
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        self.writer.close().await;
    }
}
