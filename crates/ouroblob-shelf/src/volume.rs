use std::io;
use std::marker::PhantomData;
use std::ops::Range;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::fs::File;
use compio::io::AsyncReadAt;
use compio::io::AsyncWriteAtExt;
use futures_util::future;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::ALIGN;
use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::Chunk;
use crate::chunk::ChunkHeader;
use crate::chunk::HEADER;
use crate::chunk::MAX_DATA;
use crate::chunk::MAX_HEAD;
use crate::chunk::check_blocks;
use crate::chunk::chunk_size;
use crate::chunk::data_start;
use crate::error::Error;
use crate::format::NEWER;
use crate::format::PAGE;
use crate::format::VolumeFooter;
use crate::format::VolumeHeader;
use crate::lock::Health;
use crate::lock::Lock;
use crate::volume_writer::Writer;

/// How much of a chunk is read before its length is known. Enough for all of a
/// small one.
const FIRST_READ: usize = 64 * 1024;
/// How much is read at once by who goes through all chunks.
const WINDOW: usize = 1024 * 1024;

/// A file of a shelf that takes new chunks at its end.
///
/// It stays on the thread that opened it, so writing needs no lock:
///
/// ```compile_fail
/// fn needs_send<T: Send>() {}
/// needs_send::<ouroblob_shelf::Volume>();
/// ```
#[derive(Debug)]
pub struct Volume {
    id: VolumeId,
    path: PathBuf,
    reader: Reader,
    /// The end of the file when it was opened.
    opened_len: u64,
    /// None if it is open only for reading.
    writer: Option<Rc<Writer>>,
    /// Also without a writer it stays on its thread.
    _one_thread: PhantomData<Rc<()>>,
}

impl Volume {
    /// Starts a volume in a new file, which will be at `path`. Its content is
    /// durable when this returns, unlike its name.
    pub(crate) async fn create(
        mut file: File,
        path: PathBuf,
        shelf: ShelfId,
        header: VolumeHeader,
        lock: Arc<Lock>,
        health: Health,
    ) -> Result<Self, Error> {
        file.write_all_at(header.encode(), 0).await.0.map_err(Error::io(&path))?;
        file.sync_all().await.map_err(Error::io(&path))?;
        let (uuid, id) = (header.shelf, header.id);
        let reader = Reader::new(file.clone(), path.clone(), shelf, uuid, id);
        let writer = Writer::new(file, path.clone(), shelf, uuid, id, lock, health);
        let opened_len = writer.len();
        Ok(Self { id, path, reader, opened_len, writer: Some(writer), _one_thread: PhantomData })
    }

    /// Opens an existing file only for reading, whether it is closed, was left
    /// by a crash, or is still written to elsewhere.
    pub(crate) async fn open(
        file: File,
        path: PathBuf,
        shelf: ShelfId,
        uuid: Uuid,
        id: VolumeId,
    ) -> Result<Self, Error> {
        let (reader, opened_len) = Reader::open(file, path.clone(), shelf, uuid, id).await?;
        Ok(Self { id, path, reader, opened_len, writer: None, _one_thread: PhantomData })
    }

    /// Returns the length of a file, and its footer if it is closed: all that was
    /// written to it is there, and nothing will follow.
    pub(crate) async fn inspect(
        file: &File,
        uuid: Uuid,
        id: VolumeId,
    ) -> io::Result<(u64, Option<VolumeFooter>)> {
        let len = file.metadata().await?.len();
        Ok((len, read_footer(file, len, uuid, id).await?))
    }

    /// Returns its id, which is unique in the shelf.
    pub fn id(&self) -> VolumeId {
        self.id
    }

    /// Returns the bytes written so far, with the header of the file and the
    /// zeros between chunks.
    ///
    /// If it is open only for reading, this is its length when it was opened.
    #[expect(clippy::len_without_is_empty, reason = "it is never empty")]
    pub fn len(&self) -> u64 {
        self.writer.as_ref().map_or(self.opened_len, |writer| writer.len())
    }

    /// Adds a chunk of up to 8 MiB for `owner`, which has up to 4096 bytes.
    /// `crc` is the CRC32C of `data`.
    ///
    /// When it returns the offset, the operating system has the chunk: it
    /// survives a crash of the process, but a power cut only after a
    /// [`sync`](Self::sync). Chunks that are written at the same time go to the
    /// file together.
    ///
    /// If the future is dropped, the chunk may be written or not, and nothing
    /// refers to it.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidArgument`] when the owner or the data is too long, or
    ///   the data doesn't match its CRC.
    /// - [`Error::Io`] when writing failed.
    /// - [`Error::NotWritable`] when an earlier write or sync failed, or the
    ///   volume is open only for reading.
    pub async fn write(&self, owner: Bytes, data: Bytes, crc: u32) -> Result<Offset, Error> {
        self.writer()?.write(owner, data, crc, false).await
    }

    /// Like [`write`](Self::write) and then [`sync`](Self::sync), but chunks that are
    /// written at the same time always share one sync.
    ///
    /// # Errors
    ///
    /// Same as those. If syncing failed, the chunk may be lost.
    pub async fn write_synced(&self, owner: Bytes, data: Bytes, crc: u32) -> Result<Offset, Error> {
        self.writer()?.write(owner, data, crc, true).await
    }

    /// Reads the data of a chunk, and checks it.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidArgument`] when the offset is of another volume.
    /// - [`Error::NoChunk`] when no chunk starts there.
    /// - [`Error::Damaged`] when the chunk is not as it was written.
    /// - [`Error::Io`] when reading failed.
    pub async fn read(&self, offset: Offset) -> Result<Bytes, Error> {
        self.reader.read(offset, None, None).await
    }

    /// Reads a range of the data of a chunk. It reads and checks no more than
    /// the header and the blocks of 64 KiB that have the range, so other parts
    /// may be damaged.
    ///
    /// # Errors
    ///
    /// Same as [`read`](Self::read), and [`Error::InvalidArgument`] when the
    /// range isn't in the data.
    pub async fn read_range(&self, offset: Offset, range: Range<u64>) -> Result<Bytes, Error> {
        self.reader.read(offset, Some(range), None).await
    }

    /// Reads all data of a chunk or a range of it, like the two above, but only if all of
    /// its data has this CRC32C. An offset can lead to the chunk of somebody else, whole
    /// and good, if the disk is a copy, or was put back to an older state.
    ///
    /// # Errors
    ///
    /// Same as those, and [`Error::OtherChunk`] when it is another one.
    pub async fn read_expected(
        &self,
        offset: Offset,
        crc: u32,
        range: Option<Range<u64>>,
    ) -> Result<Bytes, Error> {
        self.reader.read(offset, range, Some(crc)).await
    }

    /// Goes through all chunks in the order they were written, without their data.
    /// It reads the file in large pieces.
    ///
    /// It is for a volume that is [closed](crate::VolumeInfo::closed), or was left
    /// by a crash. That one has no footer, so nobody knows what is missing at its
    /// end, and what was not synced may look damaged. If it is still written to,
    /// this ends where the file ended when it was opened.
    pub async fn chunks(&self) -> Chunks<'_> {
        Chunks::new(&self.reader, self.len(), false).await
    }

    /// Like [`chunks`](Self::chunks), but reads and checks the data, too.
    pub async fn chunks_with_data(&self) -> Chunks<'_> {
        Chunks::new(&self.reader, self.len(), true).await
    }

    /// Waits until every chunk whose [`write`](Self::write) returned before this
    /// call is on disk.
    ///
    /// If it fails, any chunk written since the last sync that succeeded may be
    /// lost, and nobody can find out which by trying again. The volume takes no
    /// more writes then.
    ///
    /// # Errors
    ///
    /// - [`Error::Io`] when syncing failed.
    /// - [`Error::NotWritable`] when an earlier write or sync failed, or the
    ///   volume is open only for reading.
    pub async fn sync(&self) -> Result<(), Error> {
        self.writer()?.sync().await
    }

    /// Like [`sync`](Self::sync), but no write waits for it, and it does nothing if nothing
    /// was written since the last one. If it fails, the volume takes no more writes, and
    /// chunks may be lost that were written before.
    ///
    /// # Errors
    ///
    /// Same as [`sync`](Self::sync).
    pub async fn flush(&self) -> Result<(), Error> {
        self.writer()?.flush().await
    }

    /// Ends the volume: puts everything written on disk, and then a footer that
    /// says that nothing is missing.
    ///
    /// Once polled, it goes on even if the future is dropped. If the volume is
    /// open only for reading, nothing is written.
    ///
    /// # Errors
    ///
    /// Same as [`sync`](Self::sync). The volume may then be closed or not.
    pub async fn close(self) -> Result<(), Error> {
        match &self.writer {
            Some(writer) => writer.close().await,
            None => Ok(()),
        }
    }

    fn writer(&self) -> Result<&Rc<Writer>, Error> {
        self.writer.as_ref().ok_or_else(|| Error::NotWritable {
            path: self.path.clone(),
            reason: "it is open only for reading",
        })
    }
}

/// Reads the chunks of a volume. Its file may grow at the same time, or have
/// been left by a crash.
#[derive(Debug)]
struct Reader {
    file: File,
    path: PathBuf,
    shelf: ShelfId,
    uuid: Uuid,
    id: VolumeId,
}

impl Reader {
    /// The caller knows that the file is that volume.
    fn new(file: File, path: PathBuf, shelf: ShelfId, uuid: Uuid, id: VolumeId) -> Self {
        Self { file, path, shelf, uuid, id }
    }

    /// Checks that a file is that volume. Returns its length too.
    async fn open(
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
    async fn read(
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

        // The start of the chunk, with the header and the CRCs, and what can be guessed of the
        // data. For a range far from the start, that is a second part.
        let (head, later) = match range.as_ref().map(blocks_of) {
            None => (self.read_part(offset, 0..FIRST_READ).await?, None),
            Some(blocks) if blocks.is_empty() || blocks.start == 0 => {
                (self.read_part(offset, 0..MAX_HEAD + blocks.end).await?, None)
            }
            Some(blocks) => {
                // Where the data starts depends on its length, which isn't known yet
                let guess = data_start(blocks.start) + blocks.start..MAX_HEAD + blocks.end;
                let head = self.read_part(offset, 0..MAX_HEAD);
                let (head, later) = future::join(head, self.read_part(offset, guess)).await;
                // It may have failed for bytes that aren't needed. If not, reading them alone
                // fails again.
                (head?, later.ok())
            }
        };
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
        let start = data_start(len);
        let crcs = head.bytes.get(first_crc..start).ok_or_else(|| damaged("the CRCs are cut off"))?;
        let wanted = start + blocks.start..start + blocks.end;
        let data = match head.get(&wanted).or_else(|| later?.get(&wanted)) {
            Some(data) => data,
            None => {
                let had = head.bytes.get(wanted.start..wanted.end.min(head.bytes.len())).unwrap_or_default();
                let mut buf = Vec::with_capacity(wanted.len());
                buf.extend_from_slice(had);
                let buf = self.read_file(buf, offset, wanted.start + had.len()..wanted.end).await?;
                if buf.len() < wanted.len() {
                    return Err(damaged("the data is cut off"));
                }
                buf.into()
            }
        };
        let crc = check_blocks(&data, crcs).map_err(damaged)?;
        if whole && crc != header.data_crc {
            return Err(damaged("the data has a wrong CRC"));
        }
        // By its full name, as compio adds a method that hides it
        Ok(Bytes::slice(&data, range.start - blocks.start..range.end - blocks.start))
    }

    /// Returns the offset of what is at `position` in this volume.
    fn offset(&self, position: u64) -> Offset {
        Offset { shelf: self.shelf, volume: self.id, position }
    }

    /// Checks that a chunk starts at the offset, and that it was written there.
    fn check_header(&self, offset: Offset, head: &[u8]) -> Result<ChunkHeader, Error> {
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
fn share(bytes: &Bytes, range: Range<usize>) -> Bytes {
    if range.len() < bytes.len() / 2 {
        return Bytes::copy_from_slice(&bytes[range]);
    }
    Bytes::slice(bytes, range)
}

/// The blocks that have the range, up to where the last one would end if it
/// were full.
fn blocks_of(range: &Range<usize>) -> Range<usize> {
    if range.is_empty() {
        return range.start..range.start;
    }
    range.start / BLOCK * BLOCK..range.end.next_multiple_of(BLOCK)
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
    async fn new(reader: &'a Reader, len: u64, with_data: bool) -> Self {
        // If the disk can't read the footer, it may still read the chunks
        let footer = read_footer(&reader.file, len, reader.uuid, reader.id).await.ok().flatten();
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
        // If the rest of this page is empty, as after a batch, it goes on at the next one.
        // Whoever reads the header there gets the error again, if there is one.
        let page_end = before.next_multiple_of(PAGE as u64).min(self.end);
        let is_empty = |rest: &[u8]| rest.iter().all(|byte| *byte == 0);
        let at = if self.look_at(before..page_end).await.is_ok_and(is_empty) { page_end } else { before };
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
                // On to the next batch, or to the end
                let mut page = (at + 1).next_multiple_of(PAGE as u64);
                while page < self.end && !self.header(page).await.is_ok_and(|header| header.first_of_batch) {
                    page += PAGE as u64;
                }
                (self.position, self.left) = (page.min(self.end), None);
                return Some(Err(error));
            }
        };
        let chunk = async {
            let offset = self.reader.offset(at);
            let damaged = |reason| Error::Damaged { offset, reason };
            let start = data_start(header.data_len as usize);
            let end = start + header.data_len as usize;
            let mut data = None;
            // First, as this reads all of the chunk
            if self.with_data {
                let chunk = self.look_at(at..at + size(&header)).await?;
                let (Some(crcs), Some(bytes)) = (chunk.get(HEADER..start), chunk.get(start..end)) else {
                    return Err(damaged("the data is cut off"));
                };
                if check_blocks(bytes, crcs).map_err(damaged)? != header.data_crc {
                    return Err(damaged("the data has a wrong CRC"));
                }
                let before = (at - self.window_start) as usize;
                data = Some(share(&self.window, before + start..before + end));
            }
            let owner_start = at + end as u64;
            let owner = self.look_at(owner_start..owner_start + u64::from(header.owner_len)).await?;
            // A copy, which doesn't keep all of the window in memory
            let owner = Bytes::copy_from_slice(owner);
            if crc32c::crc32c(&owner) != header.owner_crc {
                return Err(damaged("the owner has a wrong CRC"));
            }
            let (len, crc) = (u64::from(header.data_len), header.data_crc);
            Ok(Chunk { offset, owner, written_ms: header.written_ms, len, crc, data })
        };
        let chunk = chunk.await;
        self.position = at + size(&header);
        self.left = self.left.map(|left| left.saturating_sub(1));
        Some(chunk)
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

    /// Returns the bytes at `wanted` in the file, or less if it ends before. If
    /// they have to be read, so are some that follow.
    async fn look_at(&mut self, wanted: Range<u64>) -> Result<&[u8], Error> {
        let window_end = self.window_start + self.window.len() as u64;
        if wanted.start < self.window_start || wanted.end > window_end {
            let kept = if (self.window_start..window_end).contains(&wanted.start) {
                // By its full name, as compio adds a method that hides it
                Bytes::slice(&self.window, (wanted.start - self.window_start) as usize..)
            } else {
                Bytes::new()
            };
            let from = wanted.start + kept.len() as u64;
            let needed = (wanted.end - from) as usize;
            let ahead = needed.max((self.end - from).min(WINDOW as u64) as usize);
            let mut len = if from >= self.careful_until { ahead } else { needed };
            let read = loop {
                let mut buf = Vec::with_capacity(kept.len() + len);
                buf.extend_from_slice(&kept);
                match read_at(&self.reader.file, buf, from, len).await {
                    // It may have failed for bytes that aren't needed
                    Err(_) if from >= self.careful_until => {
                        (self.careful_until, len) = (from + ahead as u64, needed);
                    }
                    read => break read,
                }
            };
            self.window = read.map_err(Error::io(&self.reader.path))?.into();
            self.window_start = wanted.start;
        }
        let start = (wanted.start - self.window_start) as usize;
        let end = self.window.len().min(start + (wanted.end - wanted.start) as usize);
        Ok(&self.window[start..end])
    }
}

/// The bytes a chunk takes in the file.
fn size(header: &ChunkHeader) -> u64 {
    chunk_size(header.data_len as usize, usize::from(header.owner_len)) as u64
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/volume.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/volume_sim.rs"]
mod sim_tests;
