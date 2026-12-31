//! Files that are read and written past the page cache of the system. That needs
//! memory, positions and lengths at multiples of a page.

use std::collections::VecDeque;
use std::io;
use std::mem;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::fs::File;
use compio::fs::OpenOptions;
use compio::io::AsyncReadAt;
use compio::io::AsyncWriteAtExt;
use compio::runtime::JoinHandle;
use compio::runtime::ResumeUnwind;
use compio::runtime::Runtime;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::ALIGN;
use crate::chunk::BLOCK;
use crate::chunk::CRC;
use crate::chunk::ChunkHeader;
use crate::chunk::ChunkPlace;
use crate::chunk::HEADER;
use crate::chunk::NewChunk;
use crate::chunk::check_blocks;
use crate::directory::Directory;
use crate::error::Error;
use crate::format::PAGE;
use crate::format::VolumeFooter;
use crate::format::VolumeHeader;
use crate::format::now_ms;
use crate::lock::Lock;
use crate::shelf::NEW;
use crate::shelf::Shelf;
use crate::shelf::go_on;
use crate::shelf::volume_name;
use crate::volume::read_at;

/// How much is written at once.
const PIECE: usize = 1024 * 1024;
/// How many pieces are written at the same time.
const WRITES: usize = 4;
/// A batch takes no more chunks once it has this many bytes. If a chunk is damaged, the
/// others of its batch may not be found.
const BATCH: u64 = 1024 * 1024;

/// Opens a file past the page cache, or through it if its file system can't do
/// without.
pub(crate) async fn open(dir: &Directory, name: &str, options: &OpenOptions) -> Result<File, Error> {
    match dir.open_file(name, &past_cache(options)).await {
        Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::InvalidInput => {
            dir.open_file(name, options).await
        }
        opened => opened,
    }
}

#[cfg(not(compio_sim))]
fn past_cache(options: &OpenOptions) -> OpenOptions {
    let mut options = options.clone();
    options.custom_flags(rustix::fs::OFlags::DIRECT.bits().cast_signed());
    options
}

/// A simulation has no page cache.
#[cfg(compio_sim)]
fn past_cache(options: &OpenOptions) -> OpenOptions {
    options.clone()
}

/// Returns a buffer for `len` bytes, with some that are not used before its first page.
/// What is written goes after them. It must not grow.
fn buffer(len: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(len + PAGE);
    buf.resize(start_of(&buf), 0);
    buf
}

/// Returns where the first page of a buffer starts.
fn start_of(buf: &[u8]) -> usize {
    let address = buf.as_ptr().addr();
    address.next_multiple_of(PAGE) - address
}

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
    /// The start of the volume.
    offset: Offset,
    /// The UUID of its shelf.
    shelf: Uuid,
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
        (offset, shelf): (Offset, Uuid),
        len: u64,
        footer: Option<VolumeFooter>,
    ) -> Result<Self, Error> {
        if footer.is_none() {
            // Whoever takes parity for the bytes of a file gets something else
            let page = read_at(cached, Vec::new(), 0, PAGE).await.map_err(Error::io(&path))?;
            VolumeHeader::decode(&page).map_err(|reason| Error::unreadable(offset, reason))?;
        }
        let Some(parity) = footer.and_then(|footer| footer.parity) else {
            return Ok(Self { file, path, offset, shelf, start: 0, len, crcs: None });
        };
        let start = PAGE as u64;
        // The file has all of it, as it has a footer
        let size = (parity.min(len).div_ceil(BLOCK as u64)) as usize * CRC;
        let crcs = read_at(cached, Vec::new(), start + parity.next_multiple_of(start), size).await;
        let crcs = Some(crcs.map_err(Error::io(&path))?);
        Ok(Self { file, path, offset, shelf, start, len: parity, crcs })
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
        let start = start_of(&buf);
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

    /// Checks that the chunk at `position` is the one whose data has this CRC32C. It reads only
    /// its header, from the disk itself: what the system has in memory may still be fine if the
    /// disk isn't.
    ///
    /// # Errors
    ///
    /// - [`Error::NoChunk`] when no chunk starts there.
    /// - [`Error::OtherChunk`] when it is another one.
    /// - [`Error::Damaged`] when the header is not as it was written, or this has parity, and
    ///   [`Error::Newer`] when a newer version has written it.
    /// - [`Error::Io`] when reading failed.
    pub async fn check_header(&self, position: u64, crc: u32) -> Result<(), Error> {
        let offset = Offset { position, ..self.offset };
        if self.crcs.is_some() {
            return Err(Error::Damaged { offset, reason: "it has parity, and no chunks" });
        }
        let head = self.read(position..position.saturating_add(HEADER as u64)).await?;
        let header = ChunkHeader::find(&head, offset, self.shelf)?;
        if header.data_crc == crc { Ok(()) } else { Err(Error::OtherChunk { offset }) }
    }

    /// Reads all pages that have a part of the range. There are fewer if the file ends
    /// before.
    async fn read_pages(&self, from: u64, to: u64) -> io::Result<Vec<u8>> {
        let len = (to - from) as usize;
        let pages = len.next_multiple_of(PAGE);
        let mut buf = buffer(pages);
        let start = start_of(&buf);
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

/// Writes a whole volume with chunks, from [`Reservation::data_writer`].
///
/// It goes past the page cache of the system, so that it doesn't push out what is
/// read. The volume is there only once it is [closed](Self::close). If this is dropped
/// before that, nothing stays. Closing goes on if nobody waits for it any more.
///
/// [`Reservation::data_writer`]: crate::Reservation::data_writer
#[derive(Debug)]
pub struct DataWriter {
    pieces: PieceWriter,
    builder: VolumeBuilder,
}

impl DataWriter {
    pub(crate) async fn create(shelf: Shelf, lock: Arc<Lock>) -> Result<Self, Error> {
        let mut pieces = PieceWriter::create(shelf, lock).await?;
        let info = pieces.shelf.info();
        let (builder, header) = VolumeBuilder::new(info.id, info.uuid, pieces.id);
        pieces.append(&[&header]).await?;
        Ok(Self { pieces, builder })
    }

    /// Returns the id that the volume will have.
    pub fn id(&self) -> VolumeId {
        self.pieces.id
    }

    /// Adds a chunk, like [`Volume::write`](crate::Volume::write). The offset counts only
    /// once the volume is closed.
    ///
    /// # Errors
    ///
    /// - [`Error::InvalidArgument`] when the owner or the data is too long, or the data
    ///   doesn't match its CRC. The next chunk may still be written.
    /// - [`Error::Io`] when writing this chunk or an earlier one failed.
    /// - [`Error::NotWritable`] when an earlier call failed, or was dropped before it was
    ///   done.
    pub async fn write(&mut self, owner: Bytes, data: Bytes, crc: u32) -> Result<Offset, Error> {
        let (offset, bytes) = self.builder.chunk(owner, data, crc)?;
        self.pieces.append(&bytes.iter().map(|bytes| &bytes[..]).collect::<Vec<_>>()).await?;
        Ok(offset)
    }

    /// Ends the volume. It is there, closed and on disk, when this returns its length.
    ///
    /// # Errors
    ///
    /// Same as [`write`](Self::write), but for a chunk.
    pub async fn close(self) -> Result<u64, Error> {
        self.pieces.finish(self.builder.footer()).await
    }
}

/// Makes the bytes of a volume with chunks, for those who put them somewhere else than on a
/// shelf. They are the same as those of a file.
#[derive(Debug)]
pub struct VolumeBuilder {
    shelf: ShelfId,
    place: ChunkPlace,
    /// How many bytes there are so far, and where the last batch starts.
    length: u64,
    batch_start: u64,
    chunks: u64,
}

impl VolumeBuilder {
    /// Begins a volume of a shelf. Returns its first bytes, too.
    pub fn new(shelf: ShelfId, uuid: Uuid, id: VolumeId) -> (Self, Bytes) {
        let created_ms = now_ms();
        let header = VolumeHeader { shelf: uuid, id, created_ms }.encode();
        let place =
            ChunkPlace { first_of_batch: true, shelf: uuid, volume: id, position: 0, written_ms: created_ms };
        let length = header.len() as u64;
        (Self { shelf, place, length, batch_start: length, chunks: 0 }, header.into())
    }

    /// Adds a chunk, like [`Volume::write`](crate::Volume::write). Returns where it is, and the
    /// next bytes of the volume.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] when the owner or the data is too long, or the data doesn't
    /// match its CRC. The next chunk can still be added.
    pub fn chunk(&mut self, owner: Bytes, data: Bytes, crc: u32) -> Result<(Offset, Vec<Bytes>), Error> {
        let chunk = NewChunk::new(owner, data, crc)?;
        let mut bytes = Vec::with_capacity(5);
        if self.length - self.batch_start >= BATCH {
            bytes.push(self.zeros(PAGE));
            self.batch_start = self.length;
        }
        let position = self.length;
        let first_of_batch = position == self.batch_start;
        let head = chunk.head(ChunkPlace { first_of_batch, position, written_ms: now_ms(), ..self.place });
        self.length += (head.len() + chunk.data.len() + chunk.owner.len()) as u64;
        bytes.extend([head.into(), chunk.data, chunk.owner]);
        bytes.push(self.zeros(ALIGN));
        self.chunks += 1;
        Ok((Offset { shelf: self.shelf, volume: self.place.volume, position }, bytes))
    }

    /// Ends the volume. Returns its last bytes, and how many it has in all.
    pub fn finish(mut self) -> (Vec<Bytes>, u64) {
        let footer = Bytes::from(self.footer());
        let bytes = vec![self.zeros(PAGE), footer];
        (bytes, self.length + PAGE as u64)
    }

    fn footer(&self) -> Vec<u8> {
        let ChunkPlace { shelf, volume: id, .. } = self.place;
        let (chunks, end) = (self.chunks, self.length);
        VolumeFooter { shelf, id, closed_ms: now_ms(), chunks, end, parity: None }.encode()
    }

    /// Adds zeros up to the next multiple of `align`, which is at most a page.
    fn zeros(&mut self, align: usize) -> Bytes {
        let start = self.length;
        self.length = start.next_multiple_of(align as u64);
        // By its full name, as compio adds a method that hides it
        Bytes::slice(&Bytes::from_static(&[0; PAGE]), ..(self.length - start) as usize)
    }
}

/// Writes a volume with parity, from [`Reservation::parity_writer`].
///
/// Like a [`DataWriter`](crate::DataWriter), it goes past the page cache, and leaves
/// nothing if it is dropped. The file has a page as its header, the bytes, on pages of
/// their own a CRC32C of each 64 KiB of them, and a page as its footer.
///
/// [`Reservation::parity_writer`]: crate::Reservation::parity_writer
#[derive(Debug)]
pub struct ParityWriter {
    pieces: PieceWriter,
    shelf: Uuid,
    id: VolumeId,
    len: u64,
    /// The CRCs of the blocks that are full.
    crcs: Vec<u8>,
    /// The CRC of the one that isn't.
    crc: u32,
}

impl ParityWriter {
    pub(crate) async fn create(shelf: Shelf, lock: Arc<Lock>) -> Result<Self, Error> {
        let mut pieces = PieceWriter::create(shelf, lock).await?;
        let (shelf, id, created_ms) = (pieces.shelf.info().uuid, pieces.id, now_ms());
        pieces.append(&[&VolumeHeader { shelf, id, created_ms }.encode_for_parity()]).await?;
        Ok(Self { pieces, shelf, id, len: 0, crcs: Vec::new(), crc: 0 })
    }

    /// Returns the id that the volume will have.
    pub fn id(&self) -> VolumeId {
        self.id
    }

    /// Adds the next bytes.
    ///
    /// # Errors
    ///
    /// - [`Error::Io`] when writing these or earlier ones failed.
    /// - [`Error::NotWritable`] when an earlier call failed, or was dropped before it was
    ///   done.
    pub async fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let mut rest = bytes;
        while !rest.is_empty() {
            let room = BLOCK - (self.len % BLOCK as u64) as usize;
            let (now, later) = rest.split_at(rest.len().min(room));
            self.crc = crc32c::crc32c_append(self.crc, now);
            self.len += now.len() as u64;
            if now.len() == room {
                self.end_block();
            }
            rest = later;
        }
        self.pieces.append(&[bytes]).await
    }

    fn end_block(&mut self) {
        self.crcs.extend_from_slice(&self.crc.to_le_bytes());
        self.crc = 0;
    }

    /// Ends the volume. It is there, closed and on disk, when this returns the length of
    /// its file.
    ///
    /// # Errors
    ///
    /// Same as [`write`](Self::write).
    pub async fn close(mut self) -> Result<u64, Error> {
        if !self.len.is_multiple_of(BLOCK as u64) {
            self.end_block();
        }
        self.pieces.fill_up(PAGE).await?;
        self.pieces.append(&[&self.crcs]).await?;
        let (shelf, id, end) = (self.shelf, self.id, self.pieces.len());
        let footer = VolumeFooter { shelf, id, closed_ms: now_ms(), chunks: 0, end, parity: Some(self.len) };
        self.pieces.finish(footer.encode()).await
    }
}

/// Writes a new volume from its start to its end, in large pieces.
///
/// Its file is there only once all of it is written. Until then it has a name of its own, and
/// it is removed when this is dropped.
#[derive(Debug)]
struct PieceWriter {
    file: File,
    id: VolumeId,
    shelf: Shelf,
    /// Keeps the shelf locked, and tells it that the volume is written to.
    _lock: Arc<Lock>,
    /// The next piece, in a [`buffer`].
    piece: Vec<u8>,
    /// Where it goes in the file.
    position: u64,
    writes: VecDeque<JoinHandle<BufResult<(), Vec<u8>>>>,
    /// Whether something wasn't written as it should: it failed, or was dropped
    /// before it was done.
    is_broken: bool,
    /// Whether the file has its name.
    is_done: bool,
}

impl PieceWriter {
    async fn create(shelf: Shelf, lock: Arc<Lock>) -> Result<Self, Error> {
        let created = async {
            let id = shelf.next_id().await?;
            let mut options = OpenOptions::new();
            // Whoever can't open it past the cache may have created it all the same. Nobody
            // else has the id.
            options.write(true).create(true).truncate(true);
            Ok((id, open(shelf.volumes(), &(volume_name(id) + NEW), &options).await?))
        };
        let (id, file) = created.await.inspect_err(|error| shelf.note(error))?;
        Ok(Self {
            file,
            id,
            shelf,
            _lock: lock,
            piece: buffer(PIECE),
            position: 0,
            writes: VecDeque::new(),
            is_broken: false,
            is_done: false,
        })
    }

    /// Returns the length of the volume so far.
    fn len(&self) -> u64 {
        self.position + self.piece_len() as u64
    }

    fn piece_len(&self) -> usize {
        self.piece.len() - start_of(&self.piece)
    }

    /// Returns the path that the volume will have, for messages.
    fn path(&self) -> PathBuf {
        self.shelf.volumes().path_of(&volume_name(self.id))
    }

    /// Adds all of `parts`. If it fails or is dropped before it is done, the volume can't
    /// be finished any more.
    async fn append(&mut self, parts: &[&[u8]]) -> Result<(), Error> {
        if mem::replace(&mut self.is_broken, true) {
            return Err(Error::NotWritable { path: self.path(), reason: "an earlier write failed" });
        }
        for mut part in parts.iter().copied() {
            while !part.is_empty() {
                let room = PIECE - self.piece_len();
                let (now, later) = part.split_at(part.len().min(room));
                self.piece.extend_from_slice(now);
                part = later;
                if now.len() == room {
                    self.write_piece().await?;
                }
            }
        }
        self.is_broken = false;
        Ok(())
    }

    /// Adds zeros up to the next multiple of `align`, which is at most a page.
    async fn fill_up(&mut self, align: usize) -> Result<(), Error> {
        let len = self.len().next_multiple_of(align as u64) - self.len();
        self.append(&[&[0; PAGE][..len as usize]]).await
    }

    /// Puts all on disk, and then `footer`, which must be a page. Now the volume is there. If
    /// nobody waits for it any more, it goes on all the same: the file could have its name without
    /// anybody knowing it.
    async fn finish(self, footer: Vec<u8>) -> Result<u64, Error> {
        let mut this = self;
        let finish = async move {
            this.fill_up(PAGE).await?;
            this.sync().await?;
            this.append(&[&footer]).await?;
            this.sync().await?;
            let finished = async {
                let (volumes, name) = (this.shelf.volumes(), volume_name(this.id));
                let new_name = name.clone() + NEW;
                // Not a rename, which would replace a volume that is there
                volumes.hard_link(&new_name, &name).await?;
                this.shelf.names().created(this.id);
                volumes.remove_file(&new_name).await?;
                this.shelf.names().finished(this.id);
                this.is_done = true;
                volumes.sync().await
            };
            let finished = finished.await;
            finished.inspect_err(|error| this.shelf.note(error))?;
            Ok(this.position)
        };
        go_on(finish).await
    }

    /// Writes what is left, and waits until all is on disk.
    async fn sync(&mut self) -> Result<(), Error> {
        self.write_piece().await?;
        while !self.writes.is_empty() {
            self.wait_for_one().await?;
        }
        self.file.sync_data().await.map_err(|error| self.io(error))
    }

    /// Starts to write the piece.
    async fn write_piece(&mut self) -> Result<(), Error> {
        if self.piece_len() == 0 {
            return Ok(());
        }
        let next = if self.writes.len() < WRITES {
            buffer(PIECE)
        } else {
            let mut written = self.wait_for_one().await?;
            written.truncate(start_of(&written));
            written
        };
        let (position, start) = (self.position, start_of(&self.piece));
        self.position = self.len();
        let piece = mem::replace(&mut self.piece, next);
        let mut file = self.file.clone();
        let write = async move {
            let BufResult(result, piece) = file.write_all_at(piece.slice(start..), position).await;
            BufResult(result, piece.into_inner())
        };
        self.writes.push_back(compio::runtime::spawn(write));
        Ok(())
    }

    /// Waits for the oldest write, and returns its buffer.
    async fn wait_for_one(&mut self) -> Result<Vec<u8>, Error> {
        let write = self.writes.pop_front().expect("there is one");
        let BufResult(result, piece) = write.await.resume_unwind().expect("nobody cancels it");
        result.map_err(|error| self.io(error))?;
        Ok(piece)
    }

    fn io(&self, source: io::Error) -> Error {
        let error = Error::io(self.path())(source);
        self.shelf.note(&error);
        error
    }
}

impl Drop for PieceWriter {
    fn drop(&mut self) {
        if self.is_done {
            return;
        }
        let (shelf, id) = (self.shelf.clone(), self.id);
        // If this fails, or there is no runtime any more, the next open of the shelf does it
        let remove = async move {
            if shelf.volumes().remove_file(&(volume_name(id) + NEW)).await.is_ok() {
                shelf.names().finished(id);
            }
        };
        let _ = Runtime::try_with_current(|runtime| runtime.spawn(remove).detach());
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/direct.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/direct_sim.rs"]
mod sim_tests;
