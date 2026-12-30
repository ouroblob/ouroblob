use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use compio::fs::File;
use compio::io::AsyncWriteAtExt;
use futures_channel::oneshot;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::BLOCK;
use crate::chunk::ChunkHeader;
use crate::chunk::MAX_DATA;
use crate::chunk::MAX_OWNER;
use crate::chunk::chunk_size;
use crate::clock::now_ms;
use crate::error::Error;
use crate::format::PAGE;
use crate::health::Health;
use crate::lock::Lock;
use crate::volume_footer::VolumeFooter;

/// A batch takes no more chunks once it has this many bytes.
const BATCH: usize = 16 * 1024 * 1024;

type Answer<T> = oneshot::Sender<Result<T, Error>>;

/// Everything that changes the file of a volume.
///
/// One task at a time does all writes and syncs, and nobody can cancel it: the
/// futures of the callers only wait for its answers. So a caller that goes away
/// leaves no half-written page behind, and can't take the error of a sync with
/// it. The system reports that error only once, and a sync after it succeeds
/// although data was lost.
#[derive(Debug)]
pub(crate) struct Writer {
    file: File,
    path: PathBuf,
    shelf: ShelfId,
    uuid: Uuid,
    id: VolumeId,
    /// Keeps the shelf locked, and tells it that the volume is written to.
    _lock: Arc<Lock>,
    health: Health,
    // Never borrowed across an await
    state: RefCell<State>,
}

#[derive(Debug)]
struct State {
    writes: VecDeque<Write>,
    syncs: Vec<Answer<()>>,
    close: Option<Answer<()>>,
    /// Whether the task runs.
    running: bool,
    /// Why nothing may be written any more.
    stopped: Option<&'static str>,
    /// The page where the next batch starts. The system has all before it.
    end: u64,
    /// Where the last chunk ends.
    chunks_end: u64,
    chunks: u64,
}

#[derive(Debug)]
struct Write {
    owner: Bytes,
    data: Bytes,
    data_crc: u32,
    block_crcs: Vec<u32>,
    answer: Answer<Offset>,
}

/// Chunks that are written together, on pages of their own.
struct Batch {
    start: u64,
    buf: Vec<u8>,
    chunks_end: u64,
    answers: Vec<(Answer<Offset>, Offset)>,
}

impl Writer {
    /// The file has just its header, which is on disk.
    pub(crate) fn new(
        file: File,
        path: PathBuf,
        shelf: ShelfId,
        uuid: Uuid,
        id: VolumeId,
        lock: Arc<Lock>,
        health: Health,
    ) -> Rc<Self> {
        let state = State {
            writes: VecDeque::new(),
            syncs: Vec::new(),
            close: None,
            running: false,
            stopped: None,
            end: PAGE as u64,
            chunks_end: PAGE as u64,
            chunks: 0,
        };
        Rc::new(Self { file, path, shelf, uuid, id, _lock: lock, health, state: RefCell::new(state) })
    }

    /// The length of the file.
    pub(crate) fn len(&self) -> u64 {
        self.state.borrow().end
    }

    pub(crate) async fn write(self: &Rc<Self>, owner: Bytes, data: Bytes, crc: u32) -> Result<Offset, Error> {
        if owner.len() > MAX_OWNER {
            return Err(Error::InvalidArgument { reason: "the owner is longer than 4096 bytes" });
        }
        if data.len() > MAX_DATA {
            return Err(Error::InvalidArgument { reason: "the data is longer than 8 MiB" });
        }
        let block_crcs: Vec<u32> = data.chunks(BLOCK).map(crc32c::crc32c).collect();
        // Made of the CRCs of the blocks, so that those are right as well
        let data_crc = data
            .chunks(BLOCK)
            .zip(&block_crcs)
            .fold(0, |all, (block, crc)| crc32c::crc32c_combine(all, *crc, block.len()));
        if data_crc != crc {
            return Err(Error::InvalidArgument { reason: "the data doesn't match its CRC" });
        }
        self.ask(|state, answer| {
            state.writes.push_back(Write { owner, data, data_crc, block_crcs, answer });
        })
        .await
    }

    pub(crate) async fn sync(self: &Rc<Self>) -> Result<(), Error> {
        self.ask(|state, answer| state.syncs.push(answer)).await
    }

    pub(crate) async fn close(self: &Rc<Self>) -> Result<(), Error> {
        self.ask(|state, answer| state.close = Some(answer)).await
    }

    /// Queues a request for the task, and waits for the answer.
    async fn ask<T>(self: &Rc<Self>, queue: impl FnOnce(&mut State, Answer<T>)) -> Result<T, Error> {
        let (answer, answered) = oneshot::channel();
        let start = {
            let mut state = self.state.borrow_mut();
            if let Some(reason) = state.stopped {
                return Err(self.not_writable(reason));
            }
            queue(&mut state, answer);
            !std::mem::replace(&mut state.running, true)
        };
        if start {
            compio::runtime::spawn(Task(self.clone()).run()).detach();
        }
        answered.await.unwrap_or_else(|_| Err(self.not_writable("its writer ended")))
    }

    /// Takes the next writes, and leaves out those that nobody waits for.
    fn next_batch(&self) -> Option<Batch> {
        let mut state = self.state.borrow_mut();
        let mut size = 0;
        let mut writes = Vec::new();
        while size < BATCH
            && let Some(write) = state.writes.pop_front()
        {
            if !write.answer.is_canceled() {
                size += chunk_size(write.data.len(), write.owner.len());
                writes.push(write);
            }
        }
        if writes.is_empty() {
            return None;
        }

        let start = state.end;
        let written_ms = now_ms();
        let mut buf = Vec::with_capacity(size.next_multiple_of(PAGE));
        let mut answers = Vec::with_capacity(writes.len());
        for write in writes {
            let position = start + buf.len() as u64;
            let header = ChunkHeader {
                first_of_batch: buf.is_empty(),
                owner_len: u16::try_from(write.owner.len()).expect("checked in write"),
                shelf: self.uuid,
                volume: self.id,
                position,
                written_ms,
                data_len: u32::try_from(write.data.len()).expect("checked in write"),
                data_crc: write.data_crc,
                owner_crc: crc32c::crc32c(&write.owner),
            };
            let chunk_end = buf.len() + chunk_size(write.data.len(), write.owner.len());
            buf.extend_from_slice(&header.encode());
            for crc in &write.block_crcs {
                buf.extend_from_slice(&crc.to_le_bytes());
            }
            buf.extend_from_slice(&write.data);
            buf.extend_from_slice(&write.owner);
            buf.resize(chunk_end, 0);
            answers.push((write.answer, Offset { shelf: self.shelf, volume: self.id, position }));
        }
        let chunks_end = start + buf.len() as u64;
        buf.resize(buf.len().next_multiple_of(PAGE), 0);
        Some(Batch { start, buf, chunks_end, answers })
    }

    async fn write_batch(&self, batch: Batch) {
        let end = batch.start + batch.buf.len() as u64;
        match self.write_at(batch.buf, batch.start).await {
            Ok(()) => {
                {
                    let mut state = self.state.borrow_mut();
                    state.end = end;
                    state.chunks_end = batch.chunks_end;
                    state.chunks += batch.answers.len() as u64;
                }
                for (answer, offset) in batch.answers {
                    // Whoever asked may be gone
                    let _ = answer.send(Ok(offset));
                }
            }
            Err(error) => {
                self.health.note(&error);
                // Some of the pages may be written, and must not be again
                self.stop("an earlier write failed");
                for (answer, _) in batch.answers {
                    let _ = answer.send(Err(self.io(&error)));
                }
            }
        }
    }

    async fn sync_for(&self, answers: Vec<Answer<()>>) {
        let result = self.file.sync_data().await;
        if let Err(error) = &result {
            self.health.note(error);
            self.stop("an earlier sync failed");
        }
        for answer in answers {
            let _ = answer.send(result.as_ref().map_err(|error| self.io(error)).copied());
        }
    }

    /// Writes the footer, once all before it is on disk.
    async fn finish(&self) -> io::Result<()> {
        let (footer, end) = {
            let state = self.state.borrow();
            let footer = VolumeFooter {
                shelf: self.uuid,
                id: self.id,
                closed_ms: now_ms(),
                chunks: state.chunks,
                end: state.chunks_end,
            };
            (footer, state.end)
        };
        self.file.sync_data().await?;
        self.write_at(footer.encode(), end).await?;
        self.file.sync_data().await
    }

    async fn write_at(&self, buf: Vec<u8>, position: u64) -> io::Result<()> {
        (&self.file).write_all_at(buf, position).await.0
    }

    /// Refuses everything that waits, and all that comes later.
    fn stop(&self, reason: &'static str) {
        let (writes, syncs, close) = {
            let mut state = self.state.borrow_mut();
            state.stopped = Some(reason);
            (std::mem::take(&mut state.writes), std::mem::take(&mut state.syncs), state.close.take())
        };
        for write in writes {
            let _ = write.answer.send(Err(self.not_writable(reason)));
        }
        for answer in syncs.into_iter().chain(close) {
            let _ = answer.send(Err(self.not_writable(reason)));
        }
    }

    /// The same error for each of those who wait for one operation.
    fn io(&self, error: &io::Error) -> Error {
        let source = match error.raw_os_error() {
            Some(code) => io::Error::from_raw_os_error(code),
            None => io::Error::new(error.kind(), error.to_string()),
        };
        Error::io(&self.path)(source)
    }

    fn not_writable(&self, reason: &'static str) -> Error {
        Error::NotWritable { path: self.path.clone(), reason }
    }
}

/// The task that writes. It ends when nothing is left to do.
struct Task(Rc<Writer>);

impl Task {
    async fn run(self) {
        let writer = &*self.0;
        loop {
            if let Some(batch) = writer.next_batch() {
                writer.write_batch(batch).await;
            }
            let mut syncs = std::mem::take(&mut writer.state.borrow_mut().syncs);
            syncs.retain(|answer| !answer.is_canceled());
            if !syncs.is_empty() {
                writer.sync_for(syncs).await;
            }
            let close = {
                let mut state = writer.state.borrow_mut();
                if !state.writes.is_empty() || !state.syncs.is_empty() {
                    continue;
                }
                state.running = state.close.is_some();
                state.close.take()
            };
            let Some(answer) = close else { return };
            let result = writer.finish().await.inspect_err(|error| writer.health.note(error));
            writer.stop("it is closed");
            let _ = answer.send(result.map_err(|error| writer.io(&error)));
        }
    }
}

impl Drop for Task {
    /// If the runtime went away in the middle of a write, nobody knows which
    /// pages are written.
    fn drop(&mut self) {
        if self.0.state.borrow().running {
            self.0.stop("its writer was interrupted");
        }
    }
}
