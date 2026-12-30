use std::cell::Cell;

use ouroblob_proto::WriteRequest;
use ouroblob_shelf::Error;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;

/// About the most that a volume gets.
const FULL: u64 = 256 << 20;

/// A volume that takes the chunks of a slot.
#[derive(Debug)]
pub(crate) struct OpenVolume {
    volume: Volume,
    /// The bytes of the chunks that wait to be written.
    waiting: Cell<u64>,
}

impl OpenVolume {
    pub(crate) fn new(volume: Volume) -> Self {
        Self { volume, waiting: Cell::default() }
    }

    /// Whether a chunk still fits.
    pub(crate) fn has_room(&self, chunk: &WriteRequest) -> bool {
        self.volume.len() + self.waiting.get() + size(chunk) <= FULL
    }

    /// Writes a chunk. It is on disk when this returns. Those that are written at the same
    /// time share a sync.
    pub(crate) async fn write(&self, chunk: WriteRequest) -> Result<Offset, Error> {
        let waiting = Waiting::new(self, size(&chunk));
        let offset = self.volume.write(chunk.owner, chunk.data, chunk.crc32c).await?;
        drop(waiting);
        self.volume.sync().await?;
        Ok(offset)
    }
}

/// Counts a chunk as waiting until it is dropped, also if nobody waits for it any
/// more.
struct Waiting<'a> {
    volume: &'a OpenVolume,
    bytes: u64,
}

impl<'a> Waiting<'a> {
    fn new(volume: &'a OpenVolume, bytes: u64) -> Self {
        volume.waiting.update(|waiting| waiting + bytes);
        Self { volume, bytes }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.volume.waiting.update(|waiting| waiting - self.bytes);
    }
}

fn size(chunk: &WriteRequest) -> u64 {
    (chunk.data.len() + chunk.owner.len()) as u64
}
