use std::cell::RefCell;
use std::rc::Rc;

use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;
use futures_util::future::FutureExt;
use futures_util::future::Shared;
use grpc_compio::server::Mailbox;
use grpc_compio::server::SlotContext;
use ouroblob_shelf::Shelf;

use crate::slot_reader::SlotReader;
use crate::slot_writer::SlotWriter;
use crate::slot_writer::VolumeRequest;

/// Is done once the slot stops.
pub(crate) type Stopped = Shared<oneshot::Receiver<()>>;

/// What the calls on a slot share.
#[derive(Debug)]
pub(crate) struct DataSlot {
    pub(crate) reader: SlotReader,
    pub(crate) writer: Rc<SlotWriter>,
    stop: RefCell<Option<oneshot::Sender<()>>>,
    stopped: Stopped,
}

impl DataSlot {
    pub(crate) fn new(node: UnboundedSender<VolumeRequest>, sync: bool) -> Self {
        let (stop, stopped) = oneshot::channel();
        Self {
            reader: SlotReader::new(),
            writer: SlotWriter::new(node, sync),
            stop: RefCell::new(Some(stop)),
            stopped: stopped.shared(),
        }
    }

    pub(crate) fn stopped(&self) -> Stopped {
        self.stopped.clone()
    }
}

impl Mailbox for DataSlot {
    /// All shelves that the node has now.
    type Message = Vec<Shelf>;

    async fn on_message(&self, _slot: &SlotContext<Self>, shelves: Vec<Shelf>) {
        self.writer.set_shelves(&shelves);
        self.reader.set_shelves(shelves);
    }

    /// Streams of writes never end by themselves.
    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        self.stop.take();
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        self.writer.close().await;
    }
}
