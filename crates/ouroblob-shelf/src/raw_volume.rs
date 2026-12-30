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

use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::check_blocks;
use crate::direct;
use crate::error::Error;
use crate::format::PAGE;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;
use crate::volume_reader::read_at;

/// A volume that nobody writes to any more, whose bytes are read as they are, past the
/// page cache of the system. From [`Shelf::volume_open_raw`](crate::Shelf::volume_open_raw).
///
/// Of a volume with chunks, these are all bytes of its file, and it is up to the caller
/// to check them. Of one with parity, they are what was written to it, which is
/// checked.
#[derive(Debug)]
pub struct RawVolume {
    file: File,
    path: PathBuf,
    /// The start of the volume, for errors.
    offset: Offset,
    /// Where the bytes start in the file.
    start: u64,
    len: u64,
    /// A CRC for each block, if there are any.
    crcs: Option<Vec<u8>>,
}

impl RawVolume {
    /// `cached` is the same file as `file`, but opened in the usual way. It has `len` bytes.
    pub(crate) async fn open(
        file: File,
        cached: &File,
        path: PathBuf,
        offset: Offset,
        len: u64,
        footer: Option<VolumeFooter>,
    ) -> Result<Self, Error> {
        if footer.is_none() {
            // Whoever takes parity for the bytes of a file gets something else
            let page = read_at(cached, Vec::new(), 0, PAGE).await.map_err(Error::io(&path))?;
            VolumeHeader::decode(&page).map_err(|reason| Error::Damaged { offset, reason })?;
        }
        let Some(parity) = footer.and_then(|footer| footer.parity) else {
            return Ok(Self { file, path, offset, start: 0, len, crcs: None });
        };
        let start = PAGE as u64;
        // The file has all of it, as it has a footer
        let size = (parity.min(len).div_ceil(BLOCK as u64)) as usize * CRC;
        let crcs = read_at(cached, Vec::new(), start + parity.next_multiple_of(start), size).await;
        let crcs = Some(crcs.map_err(Error::io(&path))?);
        Ok(Self { file, path, offset, start, len: parity, crcs })
    }

    /// Returns how many bytes there are.
    #[expect(clippy::len_without_is_empty, reason = "nobody needs it")]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Reads a range, which should be no longer than some MiB. Behind the end there are
    /// zeros, so the result is always as long as the range.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidArgument`] when the range ends before it starts, or is too long
    ///   for the memory.
    /// - [`Error::Damaged`] when parity is not as it was written, or the file was cut off.
    /// - [`Error::Io`] when reading failed.
    pub async fn read(&self, range: Range<u64>) -> Result<Bytes, Error> {
        let len = range.end.checked_sub(range.start).and_then(|len| usize::try_from(len).ok());
        let len = len.ok_or(Error::InvalidArgument { reason: "the range is wrong" })?;
        let align = if self.crcs.is_some() { BLOCK } else { PAGE } as u64;
        let end = range.end.min(self.len);
        if range.start >= end {
            return Ok(vec![0; len].into());
        }
        let from = range.start / align * align;
        let to = end.next_multiple_of(align).min(self.len);
        let damaged = |reason| {
            let position = self.start + from;
            Error::Damaged { offset: Offset { position, ..self.offset }, reason }
        };

        let mut buf = self.read_pages(from, to).await.map_err(Error::io(&self.path))?;
        let start = direct::start_of(&buf);
        let bytes = buf[start..].get(..(to - from) as usize).ok_or_else(|| damaged("the file is cut off"))?;
        if let Some(crcs) = &self.crcs {
            let crcs = crcs.get((from / align) as usize * CRC..).unwrap_or_default();
            check_blocks(bytes, crcs).map_err(damaged)?;
        }
        let start = start + (range.start - from) as usize;
        buf.truncate(start + (end - range.start) as usize);
        buf.resize(start + len, 0);
        // By its full name, as compio adds a method that hides it
        Ok(Bytes::slice(&buf.into(), start..))
    }

    /// Reads all pages that have a part of the range. There are fewer if the file ends
    /// before.
    async fn read_pages(&self, from: u64, to: u64) -> io::Result<Vec<u8>> {
        let len = (to - from) as usize;
        let pages = len.next_multiple_of(PAGE);
        let mut buf = direct::buffer(pages);
        let start = direct::start_of(&buf);
        // The last page of a file may not be full. Nothing can be read from the middle of
        // it on.
        while buf.len() - start < len {
            let at = buf.len();
            let position = self.start + from + (at - start) as u64;
            let BufResult(result, slice) = self.file.read_at(buf.slice(at..start + pages), position).await;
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
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/raw_volume.rs"]
mod tests;
