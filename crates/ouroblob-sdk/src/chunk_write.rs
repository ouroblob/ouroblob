use std::cell::RefCell;
use std::rc::Rc;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use futures_channel::oneshot;
use ouroblob_catalog::Chunk;
use ouroblob_meta::Cluster;
use ouroblob_proto::WriteRequest;
use ouroblob_types::Offset;

use crate::Error;
use crate::buffer_budget::Buffers;
use crate::copies::Copies;

/// A chunk that is written by a task of its own. If this is dropped, no more copies are
/// made.
#[derive(Debug)]
pub(crate) struct ChunkWrite {
    length: u64,
    crc32c: u32,
    /// Where the copies are that are confirmed so far.
    offsets: Rc<RefCell<Vec<Offset>>>,
    stored: oneshot::Receiver<Result<(), Error>>,
    task: JoinHandle<()>,
}

impl ChunkWrite {
    /// Starts to write all copies. The data counts as `buffers` until the last one is there.
    pub(crate) fn start<K: Cluster + 'static>(
        copies: Rc<Copies<K>>,
        request: WriteRequest,
        buffers: Buffers,
    ) -> Self {
        let (length, crc32c) = (request.data.len() as u64, request.crc32c);
        let offsets = Rc::<RefCell<Vec<Offset>>>::default();
        let (sender, stored) = oneshot::channel();
        let shared = offsets.clone();
        let task = spawn(async move {
            copies.write(request, &shared, sender).await;
            drop(buffers);
        });
        Self { length, crc32c, offsets, stored, task }
    }

    /// Waits until a majority of the nodes has the chunk.
    pub(crate) async fn until_stored(&mut self) -> Result<(), Error> {
        (&mut self.stored).await.expect("the task always tells it, and nobody cancels it")
    }

    /// Returns the chunk with the copies that are confirmed so far.
    pub(crate) fn chunk(&self) -> Chunk {
        Chunk { length: self.length, crc32c: self.crc32c, offsets: self.offsets.borrow().clone() }
    }

    /// Tells whether no more copies will come.
    pub(crate) fn is_done(&self) -> bool {
        self.task.is_finished()
    }

    /// Waits until no more copies will come.
    pub(crate) async fn until_done(&mut self) {
        // After a panic there are none either
        _ = (&mut self.task).await;
    }
}
