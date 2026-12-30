use std::cell::Cell;

use futures_channel::mpsc::UnboundedSender;
use ouroblob_proto::WriteRequest;
use ouroblob_shelf::Error;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

/// About the most that a volume gets.
const FULL: u64 = 256 << 20;
/// Leaves room for the chunks that come while the next volume is opened.
const NEARLY_FULL: u64 = 192 << 20;

/// A volume that takes the chunks of a slot. It is closed once nobody uses it any more.
#[derive(Debug)]
pub(crate) struct OpenVolume {
    shelf: ShelfId,
    /// It is there until this is dropped.
    volume: Option<Volume>,
    /// Where it goes then.
    closer: UnboundedSender<Volume>,
    /// The bytes of the chunks that wait to be written.
    waiting: Cell<u64>,
}

impl OpenVolume {
    pub(crate) fn new(shelf: ShelfId, volume: Volume, closer: UnboundedSender<Volume>) -> Self {
        Self { shelf, volume: Some(volume), closer, waiting: Cell::default() }
    }

    /// Returns the shelf that has it.
    pub(crate) fn shelf(&self) -> ShelfId {
        self.shelf
    }

    fn volume(&self) -> &Volume {
        self.volume.as_ref().expect("only the drop takes it")
    }

    /// Whether a chunk still fits.
    pub(crate) fn has_room(&self, chunk: &WriteRequest) -> bool {
        self.volume().len() + self.waiting.get() + size(chunk) <= FULL
    }

    /// Whether it is time to open the next one.
    pub(crate) fn is_nearly_full(&self) -> bool {
        self.volume().len() >= NEARLY_FULL
    }

    /// Writes a chunk. It is on disk when this returns. Those that are written at the same
    /// time share a sync.
    pub(crate) async fn write(&self, chunk: WriteRequest) -> Result<Offset, Error> {
        let waiting = Waiting::new(self, size(&chunk));
        let offset = self.volume().write(chunk.owner, chunk.data, chunk.crc32c).await?;
        drop(waiting);
        self.volume().sync().await?;
        Ok(offset)
    }
}

impl Drop for OpenVolume {
    fn drop(&mut self) {
        if let Some(volume) = self.volume.take() {
            // The closer goes away only with the slot
            let _ = self.closer.unbounded_send(volume);
        }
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
