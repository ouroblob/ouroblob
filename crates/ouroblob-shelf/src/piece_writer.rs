use std::collections::VecDeque;
use std::io;
use std::mem;

use compio::buf::BufResult;
use compio::buf::IntoInner;
use compio::buf::IoBuf;
use compio::io::AsyncWriteAtExt;
use compio::runtime::JoinHandle;
use compio::runtime::ResumeUnwind;

use crate::direct;
use crate::error::Error;
use crate::format::PAGE;
use crate::new_file::NewFile;
use crate::shelf::Shelf;

/// How much is written at once.
const PIECE: usize = 1024 * 1024;
/// How many pieces are written at the same time.
const WRITES: usize = 4;

/// Writes a new volume from its start to its end, past the page cache, in large
/// pieces.
#[derive(Debug)]
pub(crate) struct PieceWriter {
    file: NewFile,
    /// The next piece, in a buffer of [`direct`].
    piece: Vec<u8>,
    /// Where it goes in the file.
    position: u64,
    writes: VecDeque<JoinHandle<BufResult<(), Vec<u8>>>>,
    /// Whether something wasn't written as it should: it failed, or was dropped
    /// before it was done.
    is_broken: bool,
}

impl PieceWriter {
    pub(crate) fn new(file: NewFile) -> Self {
        Self { file, piece: direct::buffer(PIECE), position: 0, writes: VecDeque::new(), is_broken: false }
    }

    /// Returns the shelf that gets the volume.
    pub(crate) fn shelf(&self) -> &Shelf {
        self.file.shelf()
    }

    /// Returns the length of the volume so far.
    pub(crate) fn len(&self) -> u64 {
        self.position + self.piece_len() as u64
    }

    fn piece_len(&self) -> usize {
        self.piece.len() - direct::start_of(&self.piece)
    }

    /// Adds all of `parts`. If it fails or is dropped before it is done, the volume can't
    /// be finished any more.
    pub(crate) async fn append(&mut self, parts: &[&[u8]]) -> Result<(), Error> {
        if mem::replace(&mut self.is_broken, true) {
            return Err(self.broken());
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
    pub(crate) async fn fill_up(&mut self, align: usize) -> Result<(), Error> {
        let len = self.len().next_multiple_of(align as u64) - self.len();
        self.append(&[&[0; PAGE][..len as usize]]).await
    }

    /// Puts all on disk, and then `footer`, which must be a page. Now the volume is there.
    pub(crate) async fn finish(mut self, footer: &[u8]) -> Result<u64, Error> {
        self.fill_up(PAGE).await?;
        self.sync().await?;
        self.append(&[footer]).await?;
        self.sync().await?;
        let finished = self.file.finish().await;
        finished.inspect_err(|error| self.file.shelf().note(error))?;
        Ok(self.position)
    }

    /// Writes what is left, and waits until all is on disk.
    async fn sync(&mut self) -> Result<(), Error> {
        self.write_piece().await?;
        while !self.writes.is_empty() {
            self.wait_for_one().await?;
        }
        self.file.file().sync_data().await.map_err(|error| self.io(error))
    }

    /// Starts to write the piece.
    async fn write_piece(&mut self) -> Result<(), Error> {
        if self.piece_len() == 0 {
            return Ok(());
        }
        let next = if self.writes.len() < WRITES {
            direct::buffer(PIECE)
        } else {
            let mut written = self.wait_for_one().await?;
            written.truncate(direct::start_of(&written));
            written
        };
        let (position, start) = (self.position, direct::start_of(&self.piece));
        self.position = self.len();
        let piece = mem::replace(&mut self.piece, next);
        let mut file = self.file.file().clone();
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
        let error = Error::io(self.file.path())(source);
        self.file.shelf().note(&error);
        error
    }

    fn broken(&self) -> Error {
        Error::NotWritable { path: self.file.path(), reason: "an earlier write failed" }
    }
}
