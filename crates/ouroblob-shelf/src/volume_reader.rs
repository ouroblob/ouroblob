use std::io;
use std::ops::Range;
use std::path::PathBuf;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::fs::File;
use compio::io::AsyncReadAt;
use futures_util::future;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk;
use crate::chunk::ALIGN;
use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::chunk::MAX_DATA;
use crate::chunk::MAX_HEAD;
use crate::error::Error;
use crate::format::NEWER;
use crate::format::PAGE;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;

/// How much of a chunk is read before its length is known. Enough for all of a
/// small one.
const FIRST_READ: usize = 64 * 1024;

/// Bytes of a chunk, from `start` bytes after its beginning on.
struct Part {
    start: usize,
    bytes: Bytes,
}

impl Part {
    /// Returns the bytes at `range` in the chunk if this part has them all.
    fn get(&self, range: &Range<usize>) -> Option<Bytes> {
        let range = range.start.checked_sub(self.start)?..range.end.checked_sub(self.start)?;
        (range.end <= self.bytes.len()).then(|| share(&self.bytes, range))
    }
}

/// Returns part of `bytes`, which must have it. A few bytes are copied, as they
/// shouldn't keep a large buffer in memory.
pub(crate) fn share(bytes: &Bytes, range: Range<usize>) -> Bytes {
    if range.len() < bytes.len() / 2 {
        return Bytes::copy_from_slice(&bytes[range]);
    }
    Bytes::slice(bytes, range)
}

/// Reads the chunks of a volume. Its file may grow at the same time, or have
/// been left by a crash.
#[derive(Debug)]
pub(crate) struct Reader {
    pub(crate) file: File,
    pub(crate) path: PathBuf,
    shelf: ShelfId,
    uuid: Uuid,
    id: VolumeId,
}

impl Reader {
    /// The caller knows that the file is that volume.
    pub(crate) fn new(file: File, path: PathBuf, shelf: ShelfId, uuid: Uuid, id: VolumeId) -> Self {
        Self { file, path, shelf, uuid, id }
    }

    /// Checks that a file is that volume. Returns its length too.
    pub(crate) async fn open(
        file: File,
        path: PathBuf,
        shelf: ShelfId,
        uuid: Uuid,
        id: VolumeId,
    ) -> Result<(Self, u64), Error> {
        let page = read_at(&file, Vec::new(), 0, PAGE).await.map_err(Error::io(&path))?;
        let header = match VolumeHeader::decode(&page) {
            Ok(header) => header,
            Err(NEWER) => return Err(Error::Newer { offset: Offset { shelf, volume: id, position: 0 } }),
            Err(reason) => return Err(Error::Invalid { path, reason }),
        };
        if (header.shelf, header.id) != (uuid, id) {
            return Err(Error::Invalid { path, reason: "it is another volume" });
        }
        let len = file.metadata().await.map_err(Error::io(&path))?.len();
        Ok((Self::new(file, path, shelf, uuid, id), len))
    }

    /// Reads `range` of the data of a chunk, or all of it. The CRC of all is what is
    /// `expected`, if that is given.
    pub(crate) async fn read(
        &self,
        offset: Offset,
        range: Option<Range<u64>>,
        expected: Option<u32>,
    ) -> Result<Bytes, Error> {
        if (offset.shelf, offset.volume) != (self.shelf, self.id) {
            return Err(Error::InvalidArgument { reason: "the offset is of another volume" });
        }
        if range.as_ref().is_some_and(|range| range.start > range.end) {
            return Err(Error::InvalidArgument { reason: "the range ends before it starts" });
        }
        let after_data = || Error::InvalidArgument { reason: "the range ends after the data" };
        // No chunk is longer, so a wrong range can't make a huge buffer
        let range = match range {
            None => None,
            Some(range) => {
                let index = |at| usize::try_from(at).ok().filter(|at| *at <= MAX_DATA).ok_or_else(after_data);
                Some(index(range.start)?..index(range.end)?)
            }
        };

        let (head, later) = self.read_ahead(offset, range.as_ref()).await?;
        let header = self.check_header(offset, &head.bytes)?;
        if expected.is_some_and(|crc| crc != header.data_crc) {
            return Err(Error::OtherChunk { offset });
        }
        let len = header.data_len as usize;
        let whole = range.is_none();
        let range = range.unwrap_or(0..len);
        if range.end > len {
            return Err(after_data());
        }

        let damaged = |reason| Error::Damaged { offset, reason };
        let blocks = blocks_of(&range);
        let blocks = blocks.start..blocks.end.min(len);
        let first_crc = HEADER + blocks.start / BLOCK * CRC;
        let data_start = chunk::data_start(len);
        let crcs = head.bytes.get(first_crc..data_start).ok_or_else(|| damaged("the CRCs are cut off"))?;
        let data =
            self.read_data(offset, &head, later, data_start + blocks.start..data_start + blocks.end).await?;
        let crc = chunk::check_blocks(&data, crcs).map_err(damaged)?;
        if whole && crc != header.data_crc {
            return Err(damaged("the data has a wrong CRC"));
        }
        // By its full name, as compio adds a method that hides it
        Ok(Bytes::slice(&data, range.start - blocks.start..range.end - blocks.start))
    }

    /// Reads the start of the chunk, with the header and the CRCs, and what can
    /// be guessed of the data. For a range far from the start, that is a second
    /// part.
    async fn read_ahead(
        &self,
        offset: Offset,
        range: Option<&Range<usize>>,
    ) -> Result<(Part, Option<Part>), Error> {
        let Some(range) = range else {
            return Ok((self.read_part(offset, 0..FIRST_READ).await?, None));
        };
        let blocks = blocks_of(range);
        if blocks.is_empty() || blocks.start == 0 {
            return Ok((self.read_part(offset, 0..MAX_HEAD + blocks.end).await?, None));
        }
        // Where the data starts depends on its length, which isn't known yet
        let guess = chunk::data_start(blocks.start) + blocks.start..MAX_HEAD + blocks.end;
        let (head, later) =
            future::join(self.read_part(offset, 0..MAX_HEAD), self.read_part(offset, guess)).await;
        // It may have failed for bytes that aren't needed. If not, reading them
        // alone fails again.
        Ok((head?, later.ok()))
    }

    /// Returns the offset of what is at `position` in this volume.
    pub(crate) fn offset(&self, position: u64) -> Offset {
        Offset { shelf: self.shelf, volume: self.id, position }
    }

    /// Returns the footer, if the file has `len` bytes and is closed.
    pub(crate) async fn footer(&self, len: u64) -> io::Result<Option<VolumeFooter>> {
        read_footer(&self.file, len, self.uuid, self.id).await
    }

    /// Checks that a chunk starts at the offset, and that it was written there.
    pub(crate) fn check_header(&self, offset: Offset, head: &[u8]) -> Result<ChunkHeader, Error> {
        if !ChunkHeader::is_at_start_of(head) {
            return Err(Error::NoChunk { offset });
        }
        let damaged = |reason| Error::unreadable(offset, reason);
        let header = ChunkHeader::decode(head).map_err(damaged)?;
        if (header.shelf, header.volume, header.position) != (self.uuid, self.id, offset.position) {
            return Err(damaged("it was written to another place"));
        }
        Ok(header)
    }

    /// Returns the bytes at `wanted` in the chunk, and reads those that aren't in
    /// the parts.
    async fn read_data(
        &self,
        offset: Offset,
        head: &Part,
        later: Option<Part>,
        wanted: Range<usize>,
    ) -> Result<Bytes, Error> {
        if let Some(data) = head.get(&wanted).or_else(|| later?.get(&wanted)) {
            return Ok(data);
        }
        let had = head.bytes.get(wanted.start..wanted.end.min(head.bytes.len())).unwrap_or_default();
        let mut buf = Vec::with_capacity(wanted.len());
        buf.extend_from_slice(had);
        let buf = self.read_file(buf, offset, wanted.start + had.len()..wanted.end).await?;
        if buf.len() < wanted.len() {
            return Err(Error::Damaged { offset, reason: "the data is cut off" });
        }
        Ok(buf.into())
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

/// The blocks that have the range, up to where the last one would end if it
/// were full.
fn blocks_of(range: &Range<usize>) -> Range<usize> {
    if range.is_empty() {
        return range.start..range.start;
    }
    range.start / BLOCK * BLOCK..range.end.next_multiple_of(BLOCK)
}

/// Returns the length of a volume file, and its footer if it is closed.
pub(crate) async fn inspect(
    file: &File,
    uuid: Uuid,
    id: VolumeId,
) -> io::Result<(u64, Option<VolumeFooter>)> {
    let len = file.metadata().await?.len();
    let footer = read_footer(file, len, uuid, id).await?;
    Ok((len, footer))
}

/// Returns the footer of a file with `len` bytes, if it has one.
async fn read_footer(file: &File, len: u64, uuid: Uuid, id: VolumeId) -> io::Result<Option<VolumeFooter>> {
    let page = PAGE as u64;
    // The header and the footer are there, and only whole pages
    if len < 2 * page || !len.is_multiple_of(page) {
        return Ok(None);
    }
    let last = read_at(file, Vec::new(), len - page, PAGE).await?;
    Ok(VolumeFooter::decode(&last).ok().filter(|footer| {
        (footer.shelf, footer.id) == (uuid, id)
            && footer.end.checked_next_multiple_of(page) == Some(len - page)
    }))
}

/// Appends up to `len` bytes from `position` on to `buf`: fewer only if the
/// file ends before.
pub(crate) async fn read_at(file: &File, mut buf: Vec<u8>, position: u64, len: usize) -> io::Result<Vec<u8>> {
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
