use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_types::MAX_WRITE_TIME;

use crate::Client;
use crate::chunk_writer::LateChunk;
use crate::chunk_writer::LateChunks;

/// How many objects and parts may wait for their last copies at once.
const MAX_LATE: usize = 1000;
/// How often to look whether all are done.
const LOOK_EVERY: Duration = Duration::from_millis(10);

/// Counts the objects and parts that wait for their last copies.
#[derive(Debug, Default)]
pub(crate) struct LateCopies(Cell<usize>);

impl LateCopies {
    fn add(self: &Rc<Self>) -> LateCopy {
        self.0.update(|count| count + 1);
        LateCopy(self.clone())
    }
}

/// Counts as one until it is dropped.
struct LateCopy(Rc<LateCopies>);

impl Drop for LateCopy {
    fn drop(&mut self) {
        self.0.0.update(|count| count - 1);
    }
}

impl<C, K> Client<C, K> {
    /// Waits until all objects and parts that were written have the last copies that they
    /// can get now. What this client is still doing for them ends with the runtime, and
    /// then they get them from the compactor.
    pub async fn until_copied(&self) {
        while self.late.0.get() > 0 {
            sleep(LOOK_EVERY).await;
        }
    }
}

impl<C: Catalog + 'static, K> Client<C, K> {
    /// Adds the copies to the record of the owner that come after it was written, in the
    /// background. If there are too many, or their data takes too much memory, the
    /// compactor has to make them.
    pub(crate) fn add_late(&self, owner: ChunkOwner, late: LateChunks) {
        let LateChunks { chunks, started } = late;
        let is_full = self.late.0.get() >= MAX_LATE || self.buffers.used() > self.buffers.limit() / 2;
        if chunks.is_empty() || is_full {
            return;
        }
        let (catalog, running) = (self.catalog.clone(), self.late.add());
        let add = async move {
            for LateChunk { offsets, mut chunk } in chunks {
                chunk.until_done().await;
                let all = chunk.chunk().offsets;
                // What nobody refers to for so long may be deleted
                let is_in_time = started.elapsed() < MAX_WRITE_TIME;
                if all.len() > offsets.len() && is_in_time {
                    // It changes nothing unless the chunk still is as it was committed. After an
                    // error, the compactor makes another copy
                    _ = catalog.chunk_replace(&owner, &offsets, &all).await;
                }
            }
            drop(running);
        };
        spawn(add).detach();
    }
}
