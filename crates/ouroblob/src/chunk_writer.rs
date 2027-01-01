use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::mem::replace;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use bytes::BytesMut;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_catalog::PieceRecord;
use ouroblob_meta::Cluster;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::WriteRequest;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Offset;
use ouroblob_types::SMALL_CHUNK;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;
use ouroblob_types::crc32c;

use crate::buffer_budget::Buffers;
use crate::copies::Copies;
use crate::door::Door;
use crate::nodes::Nodes;
use crate::objects::BufferBudget;
use crate::objects::Client;
use crate::objects::Error;

/// How many chunks may be on their way at once.
const MAX_WRITING: usize = 8;
/// How long the first chunk of an object or part may wait until it is on its way. Then the
/// client had better try again later, and many clients give up after 30 seconds.
const MAX_WAIT: Duration = Duration::from_secs(20);
/// How long a chunk always may be. While the budget is used up, it is no longer.
const PIECE: usize = 1 << 20;
/// How long to wait for the last copies once a majority of the nodes has everything. One
/// that comes later costs another write in the catalog, and most come in this time.
const PATIENCE: Duration = Duration::from_micros(300);
/// How many objects and parts may wait for their last copies in the background at once.
const MAX_LATE: usize = 10_000;
/// How long an object or part that is stored waits for its last copies when there are too many,
/// or no memory. A client that hears nothing for long sends it again.
const MAX_ANSWER_WAIT: Duration = Duration::from_secs(5);
/// How long a writer without memory waits for the last copy of one of its chunks.
const MAX_COPY_WAIT: Duration = Duration::from_secs(20);
/// How often to look whether all are done.
const LOOK_EVERY: Duration = Duration::from_millis(10);

/// Cuts data into chunks, and writes them. If it is dropped, no more is written.
#[derive(Debug)]
pub(crate) struct ChunkWriter<K> {
    copies: Rc<Copies<K>>,
    /// For small chunks, and for the others.
    doors: [Rc<Door>; 2],
    owner: Bytes,
    budget: BufferBudget,
    size: u64,
    /// The start of the next chunk, and what is taken for it.
    buffer: BytesMut,
    buffers: Buffers,
    /// The chunks that no majority has yet.
    writing: VecDeque<ChunkWrite>,
    written: Vec<Chunk>,
    /// Those of `written` that may still get copies, with their places in it.
    copying: Vec<(usize, ChunkWrite)>,
    /// Some data may be missing.
    is_broken: bool,
    started: Stopwatch,
}

impl<K: Cluster + 'static> ChunkWriter<K> {
    pub(crate) fn new(nodes: Rc<Nodes<K>>, budget: BufferBudget, replicas: u32, owner: &ChunkOwner) -> Self {
        let replicas = usize::try_from(replicas).unwrap_or(usize::MAX);
        Self {
            doors: nodes.doors.clone(),
            copies: Rc::new(Copies::new(nodes, replicas)),
            owner: Bytes::copy_from_slice(owner.as_str().as_bytes()),
            buffers: budget.take(0),
            budget,
            size: 0,
            buffer: BytesMut::new(),
            writing: VecDeque::new(),
            written: Vec::new(),
            copying: Vec::new(),
            is_broken: false,
            started: Stopwatch::start(),
        }
    }

    /// Adds data to the end. Waits while too much of it is not confirmed yet.
    pub(crate) async fn write(&mut self, mut data: Bytes) -> Result<(), Error> {
        // If this fails, or the caller doesn't wait for its end, it stays so
        if replace(&mut self.is_broken, true) {
            return Err(Error::Broken);
        }
        self.size += data.len() as u64;
        while !data.is_empty() {
            if self.buffer.is_empty() {
                // If the budget is used up, it waits for the chunks of this writer that are on
                // their way, also for their last copies: a client that is slower is better than
                // a copy that is missing. It goes on with a small one if there are none
                let length = if self.size > MAX_CHUNK as u64 { MAX_CHUNK } else { PIECE };
                self.buffers = loop {
                    if let Some(buffers) = self.budget.try_take(length as u64) {
                        break buffers;
                    }
                    if self.confirm().await? {
                        continue;
                    }
                    let Some((_, late)) = self.copying.first_mut() else {
                        break self.budget.take(PIECE as u64);
                    };
                    late.wanted.set(true);
                    let is_done = {
                        let (done, too_long) = (pin!(late.until_done()), pin!(sleep(MAX_COPY_WAIT)));
                        matches!(select(done, too_long).await, Either::Left(_))
                    };
                    if !is_done {
                        // The client would soon give up. The writer may have a little more than
                        // the budget, if there is some left for this
                        if let Some(extra) = self.budget.try_take_late(PIECE as u64) {
                            late.extra.push(extra);
                            break self.budget.take(PIECE as u64);
                        }
                        // The compactor makes it
                        let (index, late) = self.copying.remove(0);
                        self.written[index] = late.chunk();
                        late.give_up().await;
                    }
                    self.note_copies();
                };
                self.buffer.reserve(if self.buffers.len() == MAX_CHUNK { MAX_CHUNK } else { 0 });
                if self.buffers.len() == MAX_CHUNK && data.len() >= MAX_CHUNK {
                    self.send(data.split_to(MAX_CHUNK)).await?;
                    continue;
                }
            }
            let piece = data.split_to(data.len().min(self.buffers.len() - self.buffer.len()));
            self.buffer.extend_from_slice(&piece);
            let length = self.buffer.len();
            if length == self.buffers.len()
                && (length == MAX_CHUNK || !self.buffers.try_grow((MAX_CHUNK - length) as u64))
            {
                let chunk = self.buffer.split().freeze();
                self.send(chunk).await?;
            }
        }
        self.is_broken = false;
        Ok(())
    }

    /// Writes the rest, and waits until a majority of the nodes has everything, and a moment
    /// for the other copies.
    pub(crate) async fn finish(mut self) -> Result<Written, Error> {
        if self.is_broken {
            return Err(Error::Broken);
        }
        let rest = self.buffer.split().freeze();
        if !rest.is_empty() {
            self.send(rest).await?;
        }
        while self.confirm().await? {}
        self.check_age()?;
        let copy = async {
            for (_, chunk) in &mut self.copying {
                chunk.until_done().await;
            }
        };
        // It is fine if they take longer
        _ = select(pin!(copy), pin!(sleep(PATIENCE))).await;
        self.note_copies();
        let late = self.copying.into_iter().map(|(index, chunk)| {
            let offsets = self.written[index].offsets.clone();
            LateChunk { index, offsets, chunk }
        });
        let late = late.collect();
        Ok(Written {
            size: self.size,
            chunks: self.written,
            late: LateChunks { chunks: late, started: self.started },
        })
    }

    /// When the first chunk was written, at the latest.
    pub(crate) fn started(&self) -> Stopwatch {
        self.started
    }

    fn check_age(&self) -> Result<(), Error> {
        if self.started.elapsed() < MAX_WRITE_TIME { Ok(()) } else { Err(Error::TooSlow) }
    }

    async fn send(&mut self, data: Bytes) -> Result<(), Error> {
        self.check_age()?;
        while self.writing.len() >= MAX_WRITING {
            self.confirm().await?;
        }
        let door = &self.doors[usize::from(data.len() > SMALL_CHUNK)];
        let turn = pin!(door.enter(data.len() as u64));
        let pass = if self.written.is_empty() && self.writing.is_empty() {
            // `timeout` would look at the two in a random order, which a simulation can't repeat
            match select(turn, pin!(sleep(MAX_WAIT))).await {
                Either::Left((pass, _)) => pass,
                Either::Right(_) => return Err(Error::Busy),
            }
        } else {
            // What it has written already would be lost
            turn.await
        };
        let mut buffers = replace(&mut self.buffers, self.budget.take(0));
        buffers.shrink((buffers.len() - data.len()) as u64);
        let (length, crc32c) = (data.len() as u64, crc32c(&data));
        let data = Bytes::from_owner(Counted { data, _buffers: buffers });
        let request = WriteRequest {
            crc32c,
            data,
            owner: self.owner.clone(),
            sync: false,
            announced: 0,
            frees_space: false,
        };
        let offsets = Rc::<RefCell<Vec<Offset>>>::default();
        let (sender, stored) = oneshot::channel();
        let (copies, shared, budget) = (self.copies.clone(), offsets.clone(), self.budget.clone());
        let (go_on, given_up) = oneshot::channel();
        let wanted = Rc::<Cell<bool>>::default();
        let is_wanted = wanted.clone();
        // It goes on while the caller gets more data
        let task = spawn(async move {
            let tell = |result| {
                // A node that is behind the others must not keep out what these have room for
                if Result::is_ok(&result) {
                    pass.stored();
                } else {
                    drop(pass);
                }
                // It is fine if nobody waits for it any more
                _ = sender.send(result);
            };
            let is_wanted = || is_wanted.get() || is_used_up(&budget);
            let write = pin!(copies.write(request, &shared, tell, is_wanted));
            select(write, given_up).await;
        });
        let extra = Vec::new();
        let write = ChunkWrite { length, crc32c, offsets, stored, wanted, extra, go_on, task };
        self.writing.push_back(write);
        Ok(())
    }

    /// Waits until a majority of the nodes has the next chunk. Returns false if there is none.
    async fn confirm(&mut self) -> Result<bool, Error> {
        let Some(chunk) = self.writing.front_mut() else { return Ok(false) };
        (&mut chunk.stored).await.expect("the task always tells it, and nobody cancels it")?;
        let chunk = self.writing.pop_front().expect("it is there");
        self.written.push(chunk.chunk());
        self.copying.push((self.written.len() - 1, chunk));
        self.note_copies();
        Ok(true)
    }

    /// Notes the copies that are there by now.
    fn note_copies(&mut self) {
        self.copying.retain(|(index, chunk)| {
            self.written[*index] = chunk.chunk();
            !chunk.task.is_finished()
        });
    }
}

/// The data of a chunk, which counts in the budget until nobody has it any more, whether it
/// waits or is being sent.
struct Counted {
    data: Bytes,
    _buffers: Buffers,
}

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// Whether there isn't even room for a small chunk.
fn is_used_up(budget: &BufferBudget) -> bool {
    budget.used().saturating_add(PIECE as u64) > budget.limit()
}

/// What was written, and what is still going on.
#[derive(Debug)]
pub(crate) struct Written {
    pub(crate) size: u64,
    pub(crate) chunks: Vec<Chunk>,
    pub(crate) late: LateChunks,
}

/// The chunks that may still get copies.
#[derive(Debug)]
pub(crate) struct LateChunks {
    chunks: Vec<LateChunk>,
    /// When the first chunk was written.
    started: Stopwatch,
}

/// A chunk that may still get copies.
#[derive(Debug)]
struct LateChunk {
    /// Its place among the chunks of its writer.
    index: usize,
    /// Where [`Written`] says that it is.
    offsets: Vec<Offset>,
    chunk: ChunkWrite,
}

/// A chunk that is written by a task of its own. If this is dropped, no more copies are
/// made.
#[derive(Debug)]
struct ChunkWrite {
    length: u64,
    crc32c: u32,
    /// Where the copies are that are confirmed so far.
    offsets: Rc<RefCell<Vec<Offset>>>,
    /// Says when a majority of the nodes has it, or that it fails.
    stored: oneshot::Receiver<Result<(), Error>>,
    /// Whether somebody waits until no more copies will come.
    wanted: Rc<Cell<bool>>,
    /// For what its writer has taken beyond the budget, as this one takes long.
    extra: Vec<Buffers>,
    /// When it is dropped, the task lets go of all it has, and ends.
    go_on: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl ChunkWrite {
    /// Returns the chunk with the copies that are confirmed so far.
    fn chunk(&self) -> Chunk {
        Chunk { length: self.length, crc32c: self.crc32c, offsets: self.offsets.borrow().clone() }
    }

    /// Makes no more copies. After that, its memory is free. Cancelling the task would free it
    /// only some time later.
    async fn give_up(self) {
        drop(self.go_on);
        _ = self.task.await;
    }

    /// Waits until no more copies will come.
    async fn until_done(&mut self) {
        // After a panic there are none either
        _ = (&mut self.task).await;
    }
}

/// What lists the chunks that may still get copies.
#[derive(Debug)]
pub(crate) enum LateOwner {
    /// The record of an object or a part.
    Record(ChunkOwner),
    /// A piece of a value, whose chunks are these so far.
    Piece {
        id: Uuid,
        record: PieceRecord,
        /// Its record in the store, or nothing if it has none. Then it only gets one if there are
        /// more copies.
        stored: Option<PieceRecord>,
    },
}

/// Counts the objects and parts that wait for their last copies.
#[derive(Debug, Default)]
pub(crate) struct LateCopies(Cell<usize>);

/// Counts as one until it is dropped.
struct LateCopy(Rc<LateCopies>);

impl Drop for LateCopy {
    fn drop(&mut self) {
        self.0.0.update(|count| count - 1);
    }
}

impl<C, K> Client<C, K> {
    /// Waits until all objects and parts that were written have the last copies that they
    /// can get now. What this client is still doing for them ends with the runtime, and
    /// then they get them from the compactor.
    pub async fn until_copied(&self) {
        while self.late.0.get() > 0 {
            sleep(LOOK_EVERY).await;
        }
    }
}

impl<C: Catalog + 'static, K> Client<C, K> {
    /// Adds the copies to the record of the owner that come after it was written, in the
    /// background. If there are too many, or their data takes too much memory, it waits a few
    /// seconds for them, and so does the client. The compactor makes those that don't come, or
    /// that others need the memory of.
    pub(crate) async fn add_late(&self, mut owner: LateOwner, late: LateChunks) {
        let LateChunks { chunks, started } = late;
        if chunks.is_empty() {
            return;
        }
        let must_wait = self.late.0.get() >= MAX_LATE || is_used_up(&self.buffers);
        let wanted: Vec<_> = chunks.iter().map(|late| late.chunk.wanted.clone()).collect();
        wanted.iter().for_each(|wanted| wanted.set(must_wait));
        // The bytes of those that aren't done
        let left = Rc::new(Cell::new(chunks.iter().map(|late| late.chunk.length).sum::<u64>()));
        let bytes = left.clone();
        let (catalog, running) = (self.catalog.clone(), LateCopy(self.late.clone()));
        self.late.0.update(|count| count + 1);
        let add = async move {
            let mut is_changed = false;
            for LateChunk { index, offsets, mut chunk } in chunks {
                chunk.until_done().await;
                left.update(|left| left - chunk.length);
                let all = chunk.chunk().offsets;
                // What nobody refers to for so long may be deleted
                if all.len() <= offsets.len() {
                    continue;
                }
                match &mut owner {
                    // It changes nothing unless the chunk still is as it was committed. After an
                    // error, the compactor makes another copy
                    LateOwner::Record(owner) => {
                        _ = catalog.chunk_replace(owner, &offsets, &all, started, MAX_WRITE_TIME).await;
                    }
                    LateOwner::Piece { record, .. } => {
                        record.extents[index].chunk.offsets = all;
                        is_changed = true;
                    }
                }
            }
            if let LateOwner::Piece { id, record, stored } = &owner
                && is_changed
            {
                let write = async {
                    let found = if stored.is_some() { catalog.piece_find(*id).await? } else { None };
                    // If somebody else has written it, the data has moved, and nobody needs the copies
                    if found.as_ref().map(|found| &found.record) == stored.as_ref() {
                        catalog.piece_put(*id, record, found.as_ref(), started, MAX_WRITE_TIME).await?;
                    }
                    Ok::<_, CatalogError>(())
                };
                // After an error, the compactor makes other copies
                _ = write.await;
            }
            drop(running);
        };
        if !must_wait {
            return spawn(add).detach();
        }
        if let Either::Right((_, add)) = select(Box::pin(add), pin!(sleep(MAX_ANSWER_WAIT))).await {
            // What has a place in the memory keeps it, and others wait. More than that needs some
            // of what is for this
            let is_too_much = self.buffers.used() > self.buffers.limit();
            let buffers = if is_too_much { self.buffers.try_take_late(bytes.get()) } else { None };
            if is_too_much && buffers.is_none() {
                return;
            }
            wanted.iter().for_each(|wanted| wanted.set(false));
            let go_on = async move {
                add.await;
                drop(buffers);
            };
            spawn(go_on).detach();
        }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/chunk_writer.rs"]
mod tests;
