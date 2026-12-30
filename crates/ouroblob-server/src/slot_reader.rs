use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::Status;
use lru::LruCache;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

/// The volumes that stay open: those that were read last.
const OPEN_VOLUMES: NonZeroUsize = NonZeroUsize::new(64).expect("it isn't zero");

/// Reads the chunks of all shelves of the node, for the calls on one slot.
#[derive(Debug)]
pub(crate) struct SlotReader {
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
    /// By the UUID of their shelf: another one can have its id if the cluster has lost its
    /// data.
    volumes: RefCell<LruCache<(Uuid, VolumeId), Rc<Volume>>>,
}

impl SlotReader {
    pub(crate) fn new() -> Self {
        Self { shelves: RefCell::default(), volumes: LruCache::new(OPEN_VOLUMES).into() }
    }

    /// Uses these shelves from now on, and lets go of all others.
    pub(crate) fn set_shelves(&self, shelves: Vec<Shelf>) {
        let shelves: HashMap<_, _> = shelves.into_iter().map(|shelf| (shelf.info().id, shelf)).collect();
        let mut volumes = self.volumes.borrow_mut();
        let is_gone = |uuid: Uuid| shelves.values().all(|shelf: &Shelf| shelf.info().uuid != uuid);
        let gone = volumes.iter().map(|(key, _)| *key).filter(|(uuid, _)| is_gone(*uuid));
        for key in gone.collect::<Vec<_>>() {
            volumes.pop(&key);
        }
        self.shelves.replace(shelves);
    }

    /// Reads `length` bytes of a chunk from `start` on, or all up to its end if that is
    /// 0. The chunk must have this CRC: after a disk was copied or put back, another one
    /// can be there.
    pub(crate) async fn read(
        &self,
        offset: Offset,
        crc: u32,
        start: u64,
        length: u64,
    ) -> Result<Bytes, Status> {
        let volume = self.volume(offset).await?;
        let outside = || Status::out_of_range("the range is not in the chunk");
        if length > 0 {
            let end = start.checked_add(length).ok_or_else(outside)?;
            let read = volume.read_expected(offset, crc, Some(start..end)).await;
            return read.map_err(|error| read_status(&error));
        }
        // Only the chunk itself says where it ends
        let mut data = volume.read_expected(offset, crc, None).await.map_err(|error| read_status(&error))?;
        let start = usize::try_from(start).ok().filter(|start| *start <= data.len()).ok_or_else(outside)?;
        Ok(data.split_off(start))
    }

    async fn volume(&self, offset: Offset) -> Result<Rc<Volume>, Status> {
        let Offset { shelf: id, volume, .. } = offset;
        let shelf = self.shelves.borrow().get(&id).cloned();
        let shelf =
            shelf.ok_or_else(|| Status::failed_precondition(format!("shelf {id} is not on this node")))?;
        let uuid = shelf.info().uuid;
        if let Some(open) = self.volumes.borrow_mut().get(&(uuid, volume)) {
            return Ok(open.clone());
        }
        let open = shelf.volume_open(volume).await.map_err(|error| read_status(&error))?;
        let open = Rc::new(open);
        // The node may have let go of the shelf in the meantime
        if self.shelves.borrow().get(&id).is_some_and(|shelf| shelf.info().uuid == uuid) {
            self.volumes.borrow_mut().put((uuid, volume), open.clone());
        }
        Ok(open)
    }
}

/// What a client is told when a read fails.
fn read_status(error: &Error) -> Status {
    let reason = error.to_string();
    match error {
        Error::NoVolume { .. } | Error::NoChunk { .. } | Error::OtherChunk { .. } => {
            Status::not_found(reason)
        }
        Error::Damaged { .. } | Error::Invalid { .. } => Status::data_loss(reason),
        // The offset is of this volume, so only the range can be wrong
        Error::InvalidArgument { .. } => Status::out_of_range(reason),
        _ => Status::unavailable(reason),
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/slot_reader.rs"]
mod tests;
