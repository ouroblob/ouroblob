use std::io;
use std::ops::Range;
use std::path::PathBuf;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::fs::File;
use compio::io::AsyncReadAt;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::ALIGN;
use crate::chunk::ChunkHeader;
use crate::error::Error;
use crate::format::PAGE;

/// Bytes of a chunk, from `start` bytes after its beginning on.
struct Part {
    start: usize,
    bytes: Bytes,
}

impl Part {
    /// Returns the bytes at `range` in the chunk if this part has them all.
    fn get(&self, range: &Range<usize>) -> Option<Bytes> {
        let range = range.start.checked_sub(self.start)?..range.end.checked_sub(self.start)?;
        let bytes = self.bytes.get(range.clone())?;
        // A few bytes shouldn't keep a large buffer in memory
        if bytes.len() < self.bytes.len() / 2 {
            return Some(Bytes::copy_from_slice(bytes));
        }
        Some(Bytes::slice(&self.bytes, range))
    }
}

/// Reads the chunks of a volume. Its file may grow at the same time, or have
/// been left by a crash.
#[derive(Debug)]
pub(crate) struct Reader {
    file: File,
    path: PathBuf,
    shelf: ShelfId,
    uuid: Uuid,
    id: VolumeId,
}

impl Reader {
    /// The caller knows that the file is that volume.
    pub(crate) fn new(file: File, path: PathBuf, shelf: ShelfId, uuid: Uuid, id: VolumeId) -> Self {
        Self { file, path, shelf, uuid, id }
    }

    /// Checks that a chunk starts at the offset, and that it was written there.
    fn check_header(&self, offset: Offset, head: &[u8]) -> Result<ChunkHeader, Error> {
        if !ChunkHeader::is_at_start_of(head) {
            return Err(Error::NoChunk { offset });
        }
        let damaged = |reason| Error::Damaged { offset, reason };
        let header = ChunkHeader::decode(head).map_err(damaged)?;
        if (header.shelf, header.volume, header.position) != (self.uuid, self.id, offset.position) {
            return Err(damaged("it was written to another place"));
        }
        Ok(header)
    }

    /// Reads part of the chunk, or less if the file ends before.
    async fn read_part(&self, offset: Offset, range: Range<usize>) -> Result<Part, Error> {
        let start = range.start;
        Ok(Part { start, bytes: self.read_file(Vec::new(), offset, range).await?.into() })
    }

    /// Appends the bytes at `range` in the chunk.
    async fn read_file(&self, buf: Vec<u8>, offset: Offset, range: Range<usize>) -> Result<Vec<u8>, Error> {
        // A file can't be longer than an i64, and no chunk is in the header
        let possible = PAGE as u64..i64::MAX as u64 / 2;
        if !possible.contains(&offset.position) || !offset.position.is_multiple_of(ALIGN as u64) {
            return Err(Error::NoChunk { offset });
        }
        read_at(&self.file, buf, offset.position + range.start as u64, range.len())
            .await
            .map_err(Error::io(&self.path))
    }
}

/// Appends up to `len` bytes from `position` on to `buf`: fewer only if the
/// file ends before.
async fn read_at(file: &File, mut buf: Vec<u8>, position: u64, len: usize) -> io::Result<Vec<u8>> {
    let before = buf.len();
    let end = before + len;
    buf.reserve_exact(len);
    while buf.len() < end {
        let start = buf.len();
        let at = position + (start - before) as u64;
        let BufResult(result, slice) = file.read_at(buf.slice(start..end), at).await;
        buf = slice.into_inner();
        match result {
            Ok(0) => break,
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(buf)
}
