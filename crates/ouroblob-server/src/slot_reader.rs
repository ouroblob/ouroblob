use std::cell::RefCell;
use std::collections::HashMap;

use bytes::Bytes;
use grpc_compio::Status;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

/// Reads the chunks of all shelves of the node, for the calls on one slot.
#[derive(Debug, Default)]
pub(crate) struct SlotReader {
    shelves: RefCell<HashMap<ShelfId, Shelf>>,
}

impl SlotReader {
    /// Uses these shelves from now on, and lets go of all others.
    pub(crate) fn set_shelves(&self, shelves: Vec<Shelf>) {
        self.shelves.replace(shelves.into_iter().map(|shelf| (shelf.info().id, shelf)).collect());
    }

    /// Reads `length` bytes of a chunk from `start` on, or all up to its end if that is
    /// 0.
    pub(crate) async fn read(&self, offset: Offset, start: u64, length: u64) -> Result<Bytes, Status> {
        let shelf = self.shelves.borrow().get(&offset.shelf).cloned();
        let shelf = shelf.ok_or_else(|| {
            Status::failed_precondition(format!("shelf {} is not on this node", offset.shelf))
        })?;
        let volume = shelf.volume_open(offset.volume).await.map_err(|error| read_status(&error))?;
        let outside = || Status::out_of_range("the range is not in the chunk");
        if length > 0 {
            let end = start.checked_add(length).ok_or_else(outside)?;
            return volume.read_range(offset, start..end).await.map_err(|error| read_status(&error));
        }
        // Only the chunk itself says where it ends
        let mut data = volume.read(offset).await.map_err(|error| read_status(&error))?;
        let start = usize::try_from(start).ok().filter(|start| *start <= data.len()).ok_or_else(outside)?;
        Ok(data.split_off(start))
    }
}

/// What a client is told when a read fails.
fn read_status(error: &Error) -> Status {
    let reason = error.to_string();
    match error {
        Error::NoVolume { .. } | Error::NoChunk { .. } => Status::not_found(reason),
        Error::Damaged { .. } | Error::Invalid { .. } => Status::data_loss(reason),
        // The offset is of this volume, so only the range can be wrong
        Error::InvalidArgument { .. } => Status::out_of_range(reason),
        _ => Status::unavailable(reason),
    }
}
