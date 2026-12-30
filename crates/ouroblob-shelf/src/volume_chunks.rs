use std::io;
use std::ops::Range;

use bytes::Bytes;
use ouroblob_types::Offset;

use crate::chunk;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::error::Error;
use crate::format::PAGE;
use crate::volume_reader::Reader;
use crate::volume_reader::read_at;
use crate::volume_reader::share;

/// How much is read at once.
const WINDOW: usize = 1024 * 1024;

/// A chunk that was found by going through a volume.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Chunk {
    /// Where it is.
    pub offset: Offset,
    /// Who it was written for.
    pub owner: Bytes,
    /// When it was written, in milliseconds since 1970, by the clock of the node.
    pub written_ms: u64,
    /// The length of its data.
    pub len: u64,
    /// The CRC32C of its data.
    pub crc: u32,
    /// Its data, from [`Volume::chunks_with_data`](crate::Volume::chunks_with_data).
    pub data: Option<Bytes>,
}

/// Goes through the chunks of a volume, from
/// [`Volume::chunks`](crate::Volume::chunks) or
/// [`Volume::chunks_with_data`](crate::Volume::chunks_with_data).
#[derive(Debug)]
pub struct Chunks<'a> {
    reader: &'a Reader,
    with_data: bool,
    /// Where the last chunk ends, or the file if it has no footer.
    end: u64,
    /// Whether there is a footer.
    closed: bool,
    /// How many chunks must follow, as long as that is known.
    left: Option<u64>,
    /// Where the last chunk that was found ends, or where a batch starts.
    position: u64,
    /// The last bytes that were read, from `window_start` on in the file.
    window: Bytes,
    window_start: u64,
    /// Up to here, something in the file can't be read, so nothing is read ahead.
    careful_until: u64,
}

impl<'a> Chunks<'a> {
    /// The file has `len` bytes.
    pub(crate) async fn new(reader: &'a Reader, len: u64, with_data: bool) -> Self {
        // If the disk can't read the footer, it may still read the chunks
        let footer = reader.footer(len).await.ok().flatten();
        Self {
            reader,
            with_data,
            end: footer.map_or(len, |footer| footer.end),
            closed: footer.is_some(),
            left: footer.map(|footer| footer.chunks),
            position: PAGE as u64,
            window: Bytes::new(),
            window_start: 0,
            careful_until: 0,
        }
    }

    /// Returns the next chunk, or nothing after the last one.
    ///
    /// An error doesn't end it: the next call goes on after what is damaged. That
    /// is at the next chunk if the length of the damaged one is known, and else at
    /// the next batch, which is what was written together.
    ///
    /// # Errors
    ///
    /// - [`Error::Damaged`] when what is there is not as it was written.
    /// - [`Error::Io`] when reading failed.
    pub async fn next(&mut self) -> Option<Result<Chunk, Error>> {
        // `position` changes only at the end, so that nothing is left out if the
        // future is dropped
        let before = self.position;
        let at = self.skip_zeros(before).await;
        let missing = Error::Damaged {
            offset: self.reader.offset(before),
            reason: "a chunk is missing, there or before",
        };
        if at >= self.end {
            self.position = self.end;
            // A footer knows about a chunk that ends there, and how many there are
            let some_left = self.left.take().is_some_and(|left| left > 0);
            return (self.closed && at > before || some_left).then_some(Err(missing));
        }
        let header = match self.header(at).await {
            Ok(header) if at > before && !header.first_of_batch => {
                (self.position, self.left) = (at, None);
                return Some(Err(missing));
            }
            Ok(header) => header,
            Err(error) => {
                (self.position, self.left) = (self.next_batch(at).await, None);
                return Some(Err(error));
            }
        };
        let chunk = self.chunk(at, &header).await;
        self.position = at + size(&header);
        self.left = self.left.map(|left| left.saturating_sub(1));
        Some(chunk)
    }

    /// Returns where the next page starts if the rest of this one is empty, as
    /// after a batch.
    async fn skip_zeros(&mut self, at: u64) -> u64 {
        let page_end = at.next_multiple_of(PAGE as u64).min(self.end);
        match self.look_at(at..page_end).await {
            Ok(rest) if rest.iter().all(|byte| *byte == 0) => page_end,
            // Whoever reads the header there gets the error again
            _ => at,
        }
    }

    /// Returns the header of the chunk at `at`, if all of the chunk is before the
    /// end.
    async fn header(&mut self, at: u64) -> Result<ChunkHeader, Error> {
        let (reader, end) = (self.reader, self.end);
        let offset = reader.offset(at);
        let damaged = |reason| Error::Damaged { offset, reason };
        let head = self.look_at(at..end.min(at + HEADER as u64)).await?;
        let header = reader.check_header(offset, head).map_err(|error| match error {
            Error::NoChunk { .. } => damaged("no chunk starts there"),
            error => error,
        })?;
        if at + size(&header) > end {
            return Err(damaged("the chunk is cut off"));
        }
        Ok(header)
    }

    /// Returns where the next batch after `at` starts, or the end.
    async fn next_batch(&mut self, at: u64) -> u64 {
        let mut page = (at + 1).next_multiple_of(PAGE as u64);
        while page < self.end {
            if self.header(page).await.is_ok_and(|header| header.first_of_batch) {
                return page;
            }
            page += PAGE as u64;
        }
        self.end
    }

    async fn chunk(&mut self, at: u64, header: &ChunkHeader) -> Result<Chunk, Error> {
        let offset = self.reader.offset(at);
        // First, as this reads all of the chunk
        let data = if self.with_data { Some(self.data(at, header).await?) } else { None };
        let len = header.data_len as usize;
        let owner_start = at + (chunk::data_start(len) + len) as u64;
        let owner = self.look_at(owner_start..owner_start + u64::from(header.owner_len)).await?;
        // A copy, which doesn't keep all of the window in memory
        let owner = Bytes::copy_from_slice(owner);
        if crc32c::crc32c(&owner) != header.owner_crc {
            return Err(Error::Damaged { offset, reason: "the owner has a wrong CRC" });
        }
        let (len, crc) = (len as u64, header.data_crc);
        Ok(Chunk { offset, owner, written_ms: header.written_ms, len, crc, data })
    }

    /// Returns the data of the chunk at `at`, and checks it.
    async fn data(&mut self, at: u64, header: &ChunkHeader) -> Result<Bytes, Error> {
        let offset = self.reader.offset(at);
        let damaged = |reason| Error::Damaged { offset, reason };
        let start = chunk::data_start(header.data_len as usize);
        let end = start + header.data_len as usize;
        let chunk = self.look_at(at..at + size(header)).await?;
        let (Some(crcs), Some(data)) = (chunk.get(HEADER..start), chunk.get(start..end)) else {
            return Err(damaged("the data is cut off"));
        };
        if chunk::check_blocks(data, crcs).map_err(damaged)? != header.data_crc {
            return Err(damaged("the data has a wrong CRC"));
        }
        let before = (at - self.window_start) as usize;
        Ok(share(&self.window, before + start..before + end))
    }

    /// Returns the bytes at `wanted` in the file, or less if it ends before. If
    /// they have to be read, so are some that follow.
    async fn look_at(&mut self, wanted: Range<u64>) -> Result<&[u8], Error> {
        let window_end = self.window_start + self.window.len() as u64;
        if wanted.start < self.window_start || wanted.end > window_end {
            let kept = if (self.window_start..window_end).contains(&wanted.start) {
                self.window.slice((wanted.start - self.window_start) as usize..)
            } else {
                Bytes::new()
            };
            self.window = self.read(kept, &wanted).await.map_err(Error::io(&self.reader.path))?.into();
            self.window_start = wanted.start;
        }
        let start = (wanted.start - self.window_start) as usize;
        let end = self.window.len().min(start + (wanted.end - wanted.start) as usize);
        Ok(&self.window[start..end])
    }

    /// Reads what is `wanted` and what follows. The start of it is `kept` from the
    /// last time.
    async fn read(&mut self, kept: Bytes, wanted: &Range<u64>) -> io::Result<Vec<u8>> {
        let from = wanted.start + kept.len() as u64;
        let needed = (wanted.end - from) as usize;
        let ahead = needed.max((self.end - from).min(WINDOW as u64) as usize);
        let read = async |len| {
            let mut buf = Vec::with_capacity(kept.len() + len);
            buf.extend_from_slice(&kept);
            read_at(&self.reader.file, buf, from, len).await
        };
        if from >= self.careful_until {
            if let Ok(buf) = read(ahead).await {
                return Ok(buf);
            }
            // It may have failed for bytes that aren't needed
            self.careful_until = from + ahead as u64;
        }
        read(needed).await
    }
}

/// The bytes a chunk takes in the file.
fn size(header: &ChunkHeader) -> u64 {
    chunk::chunk_size(header.data_len as usize, usize::from(header.owner_len)) as u64
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/volume_chunks.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/volume_chunks_sim.rs"]
mod sim_tests;
