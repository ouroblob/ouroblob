use std::io;
use std::marker::PhantomData;
use std::ops::Range;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use compio::fs::File;
use compio::io::AsyncWriteAtExt;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::error::Error;
use crate::health::Health;
use crate::lock::Lock;
use crate::volume_chunks::Chunks;
use crate::volume_footer::VolumeFooter;
use crate::volume_header::VolumeHeader;
use crate::volume_reader;
use crate::volume_reader::Reader;
use crate::volume_writer::Writer;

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
        volume_reader::inspect(file, uuid, id).await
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

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/volume.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/volume_sim.rs"]
mod sim_tests;
