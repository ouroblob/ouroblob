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
use ouroblob_types::SMALL_CHUNK;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::chunk::ALIGN;
use crate::chunk::ChunkPlace;
use crate::chunk::MAX_DATA;
use crate::chunk::MAX_HEAD;
use crate::chunk::MAX_OWNER;
use crate::chunk::NewChunk;
use crate::error::Error;
use crate::format::PAGE;
use crate::format::VolumeFooter;
use crate::format::now_ms;
use crate::lock::Health;
use crate::lock::Lock;
use crate::lock::Writing;

/// The most bytes that a batch has, unless a single chunk is larger.
const BATCH: u64 = 2 * LARGEST;
/// The most bytes of a volume that are not on disk, unless a single chunk is larger. The
/// next chunks wait for a sync. The system would take far more than a slow disk can write in
/// time, and then stop all writes for seconds. With many volumes, each may have less.
const MAX_UNSYNCED: u64 = 4 * LARGEST;
/// What part of that small chunks may have in addition, so that they needn't wait for large
/// ones.
const SMALL_SHARE: u64 = 8;
/// The bytes of the largest chunk, with what is around its data.
const LARGEST: u64 = (MAX_HEAD + MAX_DATA + MAX_OWNER).next_multiple_of(ALIGN) as u64;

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
    writing: Writing,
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
    /// Up to where all is on disk.
    synced: u64,
    /// Whether a sync runs that no write waits for.
    flushing: bool,
    /// Who waits for its end.
    flushed: Option<oneshot::Sender<()>>,
    /// Who waits for the end of any sync.
    sync_ended: Vec<oneshot::Sender<()>>,
    /// Tells the task that there may be room for a write.
    room: Option<oneshot::Sender<()>>,
    /// The bytes of the small chunks that went before the first one that waits.
    overtaken: u64,
    /// Whether the task syncs, or is about to.
    syncing: bool,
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
    chunk: NewChunk,
    /// Whether it must be on disk before the answer.
    synced: bool,
    answer: Answer<Offset>,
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
            synced: PAGE as u64,
            flushing: false,
            flushed: None,
            sync_ended: Vec::new(),
            room: None,
            overtaken: 0,
            syncing: false,
            stopped: None,
            end: PAGE as u64,
            chunks_end: PAGE as u64,
            chunks: 0,
        };
        let writing = Writing::new(lock, id);
        Rc::new(Self { file, path, shelf, uuid, id, writing, health, state: RefCell::new(state) })
    }

    /// The length of the file.
    pub(crate) fn len(&self) -> u64 {
        self.state.borrow().end
    }

    /// Adds a chunk, and answers once it is written, or also on disk if it should be
    /// `synced`.
    pub(crate) async fn write(
        self: &Rc<Self>,
        owner: Bytes,
        data: Bytes,
        crc: u32,
        synced: bool,
    ) -> Result<Offset, Error> {
        let chunk = NewChunk::new(owner, data, crc)?;
        self.ask(|state, answer| {
            // While the disk hangs, nothing else lets go of the data of those who gave up
            state.writes.retain(|write| !write.answer.is_canceled());
            if chunk.data.len() <= SMALL_CHUNK {
                // It may not have to wait for the others
                state.room = None;
            }
            state.writes.push_back(Write { chunk, synced, answer });
        })
        .await
    }

    pub(crate) async fn sync(self: &Rc<Self>) -> Result<(), Error> {
        self.ask(|state, answer| state.syncs.push(answer)).await
    }

    /// Returns once all is on disk that was written before this, whoever has synced it. If nobody
    /// does, it syncs next to the task, so that no write waits for it. If that fails, nothing more
    /// is written.
    pub(crate) async fn flush(self: &Rc<Self>) -> Result<(), Error> {
        let end = {
            let state = self.state.borrow();
            if let Some(reason) = state.stopped {
                return Err(self.not_writable(reason));
            }
            state.end
        };
        loop {
            if self.state.borrow().synced >= end {
                return Ok(());
            }
            if let Some(answered) = self.start_flush() {
                return answered.await.unwrap_or_else(|_| Err(self.not_writable("its writer ended")));
            }
            let ended = {
                let mut state = self.state.borrow_mut();
                if let Some(reason) = state.stopped {
                    return Err(self.not_writable(reason));
                }
                let (sender, ended) = oneshot::channel();
                state.sync_ended.push(sender);
                ended
            };
            // The one that runs may have begun before the last writes
            let _ = ended.await;
        }
    }

    /// Starts what [`flush`](Self::flush) does, unless there is nothing to do.
    fn start_flush(self: &Rc<Self>) -> Option<oneshot::Receiver<Result<(), Error>>> {
        let end = {
            let mut state = self.state.borrow_mut();
            if state.stopped.is_some() || state.flushing || state.syncing || state.synced == state.end {
                return None;
            }
            state.flushing = true;
            state.end
        };
        let (answer, answered) = oneshot::channel();
        let writer = self.clone();
        // Nobody can cancel it, as its error is told only once
        let flush = async move {
            let result = writer.file.sync_data().await;
            if let Err(error) = &result {
                writer.health.note(error);
                writer.stop("a sync failed");
            }
            {
                let mut state = writer.state.borrow_mut();
                state.flushing = false;
                if result.is_ok() {
                    state.synced = end;
                }
                // Dropping them is enough
                (state.flushed, state.room) = (None, None);
                state.sync_ended.clear();
            }
            // Those who write later only hear that a sync has failed
            if let Err(Err(error)) = answer.send(result.map_err(|error| writer.io(&error))) {
                let (shelf, volume) = (writer.shelf, writer.id);
                tracing::error!(%shelf, %volume, %error, "the disk may have lost chunks of the volume");
            }
        };
        compio::runtime::spawn(flush).detach();
        Some(answered)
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

    fn max_unsynced(&self) -> u64 {
        MAX_UNSYNCED.min(self.writing.max_unsynced())
    }

    /// Syncs all that was written. If it fails, nothing more is written.
    async fn sync_file(&self) -> Result<(), Error> {
        let flushed = {
            let mut state = self.state.borrow_mut();
            state.syncing = true;
            state.flushing.then(|| {
                let (sender, flushed) = oneshot::channel();
                state.flushed = Some(sender);
                flushed
            })
        };
        // The system tells an error only once, and that must not be the other sync
        if let Some(flushed) = flushed {
            let _ = flushed.await;
        }
        let (stopped, end) = {
            let state = self.state.borrow();
            (state.stopped, state.end)
        };
        let result = match stopped {
            Some(reason) => Err(self.not_writable(reason)),
            None => self.file.sync_data().await.map_err(|error| {
                self.health.note(&error);
                self.stop("an earlier sync failed");
                self.io(&error)
            }),
        };
        let mut state = self.state.borrow_mut();
        state.syncing = false;
        state.sync_ended.clear();
        if result.is_ok() {
            state.synced = end;
        }
        result
    }

    async fn write_at(&self, buf: Vec<u8>, position: u64) -> io::Result<()> {
        (&self.file).write_all_at(buf, position).await.0
    }

    /// Refuses everything that waits, and all that comes later.
    fn stop(&self, reason: &'static str) {
        let (writes, syncs, close) = {
            let mut state = self.state.borrow_mut();
            state.stopped = Some(reason);
            state.sync_ended.clear();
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
            // The next writes that there is room for. Whoever writes faster than the disk waits
            // here for its turn
            let mut size = 0;
            let mut writes = Vec::new();
            loop {
                let has_room = {
                    let state = &mut *writer.state.borrow_mut();
                    state.writes.retain(|write| !write.answer.is_canceled());
                    let unsynced = state.end - state.synced;
                    let max = writer.max_unsynced();
                    let room = max.saturating_sub(unsynced).min(BATCH) as usize;
                    // A single one that is larger than all the room goes alone
                    let fits = |size: usize, next: usize| (size == 0 && unsynced == 0) || size + next <= room;
                    let is_small = |write: &Write| write.chunk.data.len() <= SMALL_CHUNK;
                    // While the next one has no room, small ones go before it, but only so many
                    // that it gets its turn, too
                    if state.writes.front().is_some_and(|next| !fits(0, next.chunk.size())) {
                        let mut index = 0;
                        while let Some(write) = state.writes.get(index) {
                            let next = write.chunk.size();
                            if is_small(write) && state.overtaken + next as u64 <= max / SMALL_SHARE {
                                state.overtaken += next as u64;
                                size += next;
                                writes.extend(state.writes.remove(index));
                            } else {
                                index += 1;
                            }
                        }
                    }
                    if writes.is_empty() {
                        while let Some(write) =
                            state.writes.pop_front_if(|write| fits(size, write.chunk.size()))
                        {
                            state.overtaken = 0;
                            size += write.chunk.size();
                            writes.push(write);
                        }
                    }
                    if !writes.is_empty() || state.writes.is_empty() {
                        break;
                    }
                    let (sender, has_room) = oneshot::channel();
                    state.room = Some(sender);
                    has_room
                };
                // One may run already. If it fails, no writes are left
                self.0.start_flush();
                let _ = has_room.await;
            }
            // Those that are written, and must be on disk before they are answered
            let mut unsynced = Vec::new();
            if !writes.is_empty() {
                let start = writer.len();
                let written_ms = now_ms();
                let mut buf = Vec::with_capacity(size.next_multiple_of(PAGE));
                let mut chunks = Vec::with_capacity(writes.len());
                for Write { chunk, synced, answer } in writes {
                    let position = start + buf.len() as u64;
                    let place = ChunkPlace {
                        first_of_batch: buf.is_empty(),
                        shelf: writer.uuid,
                        volume: writer.id,
                        position,
                        written_ms,
                    };
                    let chunk_end = buf.len() + chunk.size();
                    buf.extend_from_slice(&chunk.head(place));
                    buf.extend_from_slice(&chunk.data);
                    buf.extend_from_slice(&chunk.owner);
                    buf.resize(chunk_end, 0);
                    let offset = Offset { shelf: writer.shelf, volume: writer.id, position };
                    chunks.push((offset, synced, answer));
                }
                let chunks_end = start + buf.len() as u64;
                buf.resize(buf.len().next_multiple_of(PAGE), 0);
                let end = start + buf.len() as u64;
                if let Err(error) = writer.write_at(buf, start).await {
                    writer.health.note(&error);
                    // Some of the pages may be written, and must not be again
                    writer.stop("an earlier write failed");
                    for (_, _, answer) in chunks {
                        let _ = answer.send(Err(writer.io(&error)));
                    }
                } else {
                    let stopped = {
                        let mut state = writer.state.borrow_mut();
                        state.end = end;
                        state.chunks_end = chunks_end;
                        state.chunks += chunks.len() as u64;
                        state.stopped
                    };
                    for (offset, synced, answer) in chunks {
                        // Whoever asked may be gone
                        match stopped {
                            // A sync has failed in the meantime
                            Some(reason) => _ = answer.send(Err(writer.not_writable(reason))),
                            None if synced => unsynced.push((offset, answer)),
                            None => _ = answer.send(Ok(offset)),
                        }
                    }
                    let is_due = {
                        let state = writer.state.borrow();
                        // One that somebody waits for comes next, and does the same
                        let is_asked = state.syncs.iter().any(|sync| !sync.is_canceled());
                        // Early enough that the next writes rarely wait
                        let is_much = state.end - state.synced >= writer.max_unsynced() / 4;
                        unsynced.is_empty() && !is_asked && is_much
                    };
                    if is_due {
                        self.0.start_flush();
                    }
                }
            }

            let mut syncs = std::mem::take(&mut writer.state.borrow_mut().syncs);
            syncs.retain(|answer| !answer.is_canceled());
            if !syncs.is_empty() || !unsynced.is_empty() {
                let result = writer.sync_file().await;
                let result = || match &result {
                    Ok(()) => Ok(()),
                    Err(Error::Io { source, .. }) => Err(writer.io(source)),
                    Err(_) => Err(writer.not_writable("an earlier sync failed")),
                };
                for answer in syncs {
                    let _ = answer.send(result());
                }
                for (offset, answer) in unsynced {
                    let _ = answer.send(result().map(|()| offset));
                }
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
            let (footer, end) = {
                let state = writer.state.borrow();
                let footer = VolumeFooter {
                    shelf: writer.uuid,
                    id: writer.id,
                    closed_ms: now_ms(),
                    chunks: state.chunks,
                    end: state.chunks_end,
                    parity: None,
                };
                (footer, state.end)
            };
            // The footer comes once all before it is on disk
            let finish = async {
                writer.sync_file().await?;
                writer.write_at(footer.encode(), end).await.map_err(|error| {
                    writer.health.note(&error);
                    writer.io(&error)
                })?;
                writer.sync_file().await
            };
            let result = finish.await;
            if result.is_ok() {
                writer.writing.closed();
            }
            writer.stop("it is closed");
            let _ = answer.send(result);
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
