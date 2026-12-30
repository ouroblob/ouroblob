use std::cell::RefCell;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_shelf::Error;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::Offset;

/// The chunks that were synced, and must be there whatever happens.
#[derive(Debug, Default)]
pub struct Synced(RefCell<Vec<(Offset, Bytes)>>);

impl Synced {
    /// Writes a few chunks to a new volume in up to 5 seconds, syncs at times,
    /// and may close it at the end.
    ///
    /// # Errors
    ///
    /// The first one, after which it stops.
    pub async fn write_volume(&self, reservation: Reservation) -> Result<(), Error> {
        let volume = reservation.volume_create().await?;
        let mut written = Vec::new();
        for _ in 0..=below(4) {
            let data = Bytes::from(vec![below(256) as u8; below(20_000) as usize]);
            let crc = crc32c::crc32c(&data);
            let offset = volume.write(Bytes::from_static(b"owner"), data.clone(), crc).await?;
            written.push((offset, data));
            if chance(0.5) {
                volume.sync().await?;
                self.0.borrow_mut().append(&mut written);
            }
            sleep(Duration::from_millis(below(1000))).await;
        }
        if chance(0.7) {
            volume.close().await?;
            self.0.borrow_mut().append(&mut written);
        }
        Ok(())
    }

    /// Returns the number of chunks.
    pub fn count(&self) -> usize {
        self.0.borrow().len()
    }

    /// Reads all chunks, which must be on these shelves.
    ///
    /// # Panics
    ///
    /// When one is missing, or not as it was written.
    pub async fn check(&self, shelves: &[Shelf]) {
        let chunks = self.0.borrow().clone();
        for (offset, data) in chunks {
            let shelf = shelves.iter().find(|shelf| shelf.info().id == offset.shelf);
            let shelf = shelf.unwrap_or_else(|| panic!("the shelf of {offset} is not there"));
            let volume = shelf.volume_open(offset.volume).await;
            let read = volume.unwrap_or_else(|error| panic!("{offset}: {error}")).read(offset).await;
            assert!(
                read.as_ref().is_ok_and(|read| *read == data),
                "{offset} was {} bytes: {read:?}",
                data.len()
            );
        }
    }
}
