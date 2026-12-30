use std::cell::Cell;
use std::time::Duration;
use std::time::Instant;

use futures_channel::mpsc::UnboundedSender;
use ouroblob_proto::WriteRequest;
use ouroblob_shelf::Error;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;

/// About the most that a volume gets.
const FULL: u64 = 256 << 20;
/// Leaves room for the chunks that come while the next volume is opened.
const NEARLY_FULL: u64 = 192 << 20;
/// How long a volume takes chunks once it has some. Only a closed volume can be
/// compacted.
const MAX_AGE: Duration = Duration::from_secs(60 * 60);

/// A volume that takes the chunks of a slot. It is closed once nobody uses it any more.
#[derive(Debug)]
pub(crate) struct OpenVolume {
    /// The UUID of its shelf.
    shelf: Uuid,
    /// It is there until this is dropped.
    volume: Option<Volume>,
    /// Where it goes then.
    closer: UnboundedSender<Volume>,
    /// The bytes of the chunks that are not confirmed yet.
    waiting: Cell<u64>,
    /// Its length without any chunk.
    empty_len: u64,
    /// When it was first seen with chunks.
    has_chunks_since: Cell<Option<Instant>>,
}

impl OpenVolume {
    pub(crate) fn new(shelf: Uuid, volume: Volume, closer: UnboundedSender<Volume>) -> Self {
        let empty_len = volume.len();
        let (waiting, has_chunks_since) = (Cell::default(), Cell::default());
        Self { shelf, volume: Some(volume), closer, waiting, empty_len, has_chunks_since }
    }

    /// Returns the UUID of the shelf that has it.
    pub(crate) fn shelf(&self) -> Uuid {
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

    /// Looks whether it has had chunks for so long that it should be closed. Looking from
    /// time to time also counts those whose writers have given up.
    pub(crate) fn is_old(&self) -> bool {
        if self.volume().len() == self.empty_len {
            return false;
        }
        let since = self.has_chunks_since.get().unwrap_or_else(Instant::now);
        self.has_chunks_since.set(Some(since));
        since.elapsed() >= MAX_AGE
    }

    /// Puts on disk what was written since the last time. No write waits for it. If it fails,
    /// the volume takes no more chunks, and may have lost some.
    pub(crate) async fn flush(&self) -> Result<(), Error> {
        self.volume().flush().await
    }

    /// Writes a chunk. If it should be on disk when this returns, it shares the sync with
    /// others that are written at the same time.
    pub(crate) async fn write(&self, chunk: WriteRequest) -> Result<Offset, Error> {
        let _waiting = Waiting::new(self, size(&chunk));
        let WriteRequest { data, owner, crc32c, sync } = chunk;
        match sync {
            true => self.volume().write_synced(owner, data, crc32c).await,
            false => self.volume().write(owner, data, crc32c).await,
        }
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
