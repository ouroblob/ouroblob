//! Calls to nodes that don't take long. Nodes that fail are left alone for a while.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Range;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::CopyState;
use crate::Error;
use crate::ExpectedCopy;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeList;
use crate::VolumeWriter;
use crate::view::ClusterView;

/// How long a call may take that needs little of the disk.
const QUICK: Duration = Duration::from_secs(10);
/// How long it may take to read or write a chunk, or to find the next one of a volume.
const CHUNK: Duration = Duration::from_secs(30);
/// How long the list of a shelf may take, or to put a whole volume on disk. A node gives up
/// on a volume after as long.
const LONG: Duration = Duration::from_secs(55);

/// Keeps what is read from each node, and written to it, below a number of bytes per second.
#[derive(Debug)]
pub(crate) struct Rates {
    ordinary: u64,
    repair: u64,
    /// Whether to go as fast as repairs may.
    pub(crate) is_repair: Cell<bool>,
    /// When all that was taken so far has had its time.
    done: RefCell<HashMap<NodeId, Instant>>,
    rng: RefCell<fastrand::Rng>,
}

impl Rates {
    pub(crate) fn new(ordinary: u64, repair: u64) -> Self {
        let (is_repair, done) = Default::default();
        let rng = RefCell::new(fastrand::Rng::with_seed(Uuid::new_v4().as_u128() as u64));
        Self { ordinary: ordinary.max(1), repair: repair.max(1), is_repair, done, rng }
    }

    /// Chooses one of these nodes for new data. One with a higher number is more likely, in
    /// proportion, but of two such choices it takes the node with less to do.
    pub(crate) fn choose(&self, nodes: &[(NodeId, u64)]) -> Option<NodeId> {
        let choose = || {
            let sum = nodes.iter().map(|(_, weight)| weight).sum::<u64>();
            let mut at = self.rng.borrow_mut().u64(0..sum.max(1));
            nodes.iter().find(|(_, weight)| {
                let is_here = at < *weight;
                at = at.saturating_sub(*weight);
                is_here
            })
        };
        let done = self.done.borrow();
        let wait = |node: NodeId| {
            done.get(&node).map_or(Duration::ZERO, |done| done.saturating_duration_since(Instant::now()))
        };
        let (first, second) = (choose()?.0, choose()?.0);
        Some(if wait(second) < wait(first) { second } else { first })
    }

    /// Returns how long to wait until as many bytes may be read or written, after those that
    /// were taken before.
    pub(crate) fn take(&self, node: NodeId, bytes: u64) -> Duration {
        let now = Instant::now();
        let mut done = self.done.borrow_mut();
        let per_second = if self.is_repair.get() { self.repair } else { self.ordinary };
        let start = done.get(&node).map_or(now, |done| now.max(*done));
        done.insert(node, start + Duration::from_secs_f64(bytes as f64 / per_second as f64));
        start - now
    }
}

/// The nodes, of which those are left alone for a while that fail.
///
/// Each call is on the heap: over the network it is a future of about 25 KiB, which would be
/// a part of everything that waits for it, down to the whole round.
#[derive(Debug)]
pub(crate) struct Watched<N> {
    nodes: Rc<N>,
    health: Rc<Health>,
    pub(crate) rates: Rc<Rates>,
    view: Rc<RefCell<Rc<ClusterView>>>,
    /// Whether to ask also those that have failed a moment ago.
    is_patient: bool,
}

impl<N> Clone for Watched<N> {
    fn clone(&self) -> Self {
        let (nodes, health, view) = (self.nodes.clone(), self.health.clone(), self.view.clone());
        Self { nodes, health, rates: self.rates.clone(), view, is_patient: self.is_patient }
    }
}

impl<N> Watched<N> {
    /// Finds the node of a shelf in `view`.
    pub(crate) fn new(nodes: N, view: Rc<RefCell<Rc<ClusterView>>>, rates: Rates) -> Self {
        let (nodes, health) = (Rc::new(nodes), Rc::default());
        Self { nodes, health, rates: Rc::new(rates), view, is_patient: false }
    }

    /// Waits until as many bytes may be read from a shelf.
    pub(crate) async fn take(&self, shelf: ShelfId, bytes: u64) {
        let wait = self.owner(shelf).map_or(Duration::ZERO, |node| self.rates.take(node, bytes));
        if !wait.is_zero() {
            sleep(wait).await;
        }
    }

    /// Asks also nodes that have failed a moment ago, for what nobody else can tell.
    pub(crate) fn patient(&self) -> Self {
        Self { is_patient: true, ..self.clone() }
    }

    /// Whether a node can be expected to do that.
    pub(crate) fn is_good(&self, node: NodeId, purpose: Purpose) -> bool {
        self.health.is_good(node, purpose)
    }

    /// Whether the node of a shelf, if there is one, can be expected to read from it.
    pub(crate) fn can_read(&self, shelf: ShelfId) -> bool {
        self.owner(shelf).is_none_or(|node| self.is_good(node, Purpose::Read))
    }

    /// Refuses a shelf that a node has picked for new data, but that should become empty. The
    /// node finds out about that a moment later.
    fn check_stays(&self, shelf: ShelfId) -> Result<(), Error> {
        if self.view.borrow().leaving.contains_key(&shelf) { Err(Error::Leaving { shelf }) } else { Ok(()) }
    }

    fn owner(&self, shelf: ShelfId) -> Option<NodeId> {
        self.view.borrow().shelves.get(&shelf).copied()
    }

    async fn call<T>(
        &self,
        node: Option<NodeId>,
        purpose: Purpose,
        limit: Duration,
        call: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        if let Some(node) = node
            && !self.is_patient
            && !self.is_good(node, purpose)
        {
            return Err(Error::Node(format!("node {node} has failed a moment ago")));
        }
        let (result, outcome) = in_time(limit, call).await;
        if let Some(node) = node {
            self.health.note(node, purpose, outcome);
        }
        result
    }
}

/// Waits for a call, but not forever, and tells what it says about the node.
async fn in_time<T>(
    limit: Duration,
    call: impl Future<Output = Result<T, Error>>,
) -> (Result<T, Error>, Outcome) {
    // An answer in the last moment counts. `timeout` would look at the two in a random order
    match select(pin!(call), pin!(sleep(limit))).await {
        Either::Left((result, _)) => {
            let outcome = match &result {
                Err(Error::Node(_)) => Outcome::Failed,
                // It was not even asked
                Err(Error::Away(_) | Error::Cluster(_)) => Outcome::Unknown,
                // It has answered, also if that was no good news
                _ => Outcome::Works,
            };
            (result, outcome)
        }
        Either::Right(_) => (Err(Error::Node("no answer".to_owned())), Outcome::Costly),
    }
}

type Chunks<'a> = LocalBoxStream<'a, Result<ListedChunk, Error>>;

impl<N: Nodes> Watched<N> {
    /// Returns the next chunk of a volume and the rest, or nothing after the last one or an
    /// error of the node.
    async fn next_chunk<'a>(
        &self,
        volume: VolumeKey,
        chunks: Option<Chunks<'a>>,
    ) -> Option<(Result<ListedChunk, Error>, Option<Chunks<'a>>)> {
        let mut chunks = chunks?;
        let next = Box::pin(async { chunks.next().await.transpose() });
        match self.call(self.owner(volume.shelf), Purpose::Read, CHUNK, next).await {
            Ok(chunk) => Some((Ok(chunk?), Some(chunks))),
            Err(error @ Error::Node(_)) => Some((Err(error), None)),
            Err(error) => Some((Err(error), Some(chunks))),
        }
    }
}

impl<N: Nodes> Nodes for Watched<N> {
    type Writer = WatchedWriter<N::Writer>;

    async fn volume_list(&self, shelf: ShelfId) -> Result<VolumeList, Error> {
        self.call(self.owner(shelf), Purpose::Read, LONG, Box::pin(self.nodes.volume_list(shelf))).await
    }

    fn chunk_list(&self, volume: VolumeKey) -> Chunks<'_> {
        let chunks = Some(self.nodes.chunk_list(volume));
        stream::unfold(chunks, move |chunks| self.next_chunk(volume, chunks)).boxed_local()
    }

    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error> {
        let delete = Box::pin(self.nodes.volume_delete(volume));
        self.call(self.owner(volume.shelf), Purpose::Delete, QUICK, delete).await
    }

    async fn chunk_read(&self, offset: Offset, crc32c: u32) -> Result<Bytes, Error> {
        let read = Box::pin(self.nodes.chunk_read(offset, crc32c));
        self.call(self.owner(offset.shelf), Purpose::Read, CHUNK, read).await
    }

    async fn chunk_write(
        &self,
        node: NodeId,
        owner: Bytes,
        data: Bytes,
        frees_space: bool,
    ) -> Result<Offset, Error> {
        let wait = self.rates.take(node, data.len() as u64);
        if !wait.is_zero() {
            sleep(wait).await;
        }
        let write = Box::pin(self.nodes.chunk_write(node, owner, data, frees_space));
        let offset = self.call(Some(node), Purpose::Write, CHUNK, write).await?;
        self.check_stays(offset.shelf)?;
        Ok(offset)
    }

    async fn volume_create(
        &self,
        node: NodeId,
        kind: VolumeKind,
        length: u64,
        frees_space: bool,
    ) -> Result<Self::Writer, Error> {
        let create = Box::pin(self.nodes.volume_create(node, kind, length, frees_space));
        let writer = self.call(Some(node), Purpose::Write, QUICK, create).await;
        if writer.is_err() {
            // All that was written for the group is lost
            self.health.note(node, Purpose::Write, Outcome::Costly);
        }
        let writer = writer?;
        self.check_stays(writer.volume().shelf)?;
        let (health, rates) = (self.health.clone(), self.rates.clone());
        Ok(WatchedWriter { writer, node, health, rates })
    }

    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error> {
        let read = Box::pin(self.nodes.volume_read(volume, range));
        self.call(self.owner(volume.shelf), Purpose::Read, QUICK, read).await
    }

    async fn clock(&self, node: NodeId) -> Result<u64, Error> {
        self.call(Some(node), Purpose::Read, QUICK, Box::pin(self.nodes.clock(node))).await
    }

    async fn chunk_check(&self, shelf: ShelfId, copies: &[ExpectedCopy]) -> Result<Vec<CopyState>, Error> {
        let check = Box::pin(self.nodes.chunk_check(shelf, copies));
        self.call(self.owner(shelf), Purpose::Read, CHUNK, check).await
    }
}

/// Writes a volume to a node, which is left alone for a while if that fails. It never waits,
/// as the node gives up on a volume that gets nothing for a while. But whoever reads from the
/// node next waits longer.
#[derive(Debug)]
pub(crate) struct WatchedWriter<W> {
    writer: W,
    node: NodeId,
    health: Rc<Health>,
    rates: Rc<Rates>,
}

impl<W> WatchedWriter<W> {
    fn note<T>(
        health: &Health,
        node: NodeId,
        (result, outcome): (Result<T, Error>, Outcome),
    ) -> Result<T, Error> {
        // All that was written for the group is lost
        let outcome = if outcome == Outcome::Failed { Outcome::Costly } else { outcome };
        health.note(node, Purpose::Write, outcome);
        result
    }
}

impl<W: VolumeWriter> VolumeWriter for WatchedWriter<W> {
    fn volume(&self) -> VolumeKey {
        self.writer.volume()
    }

    async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        self.rates.take(self.node, data.len() as u64);
        let written = in_time(LONG, Box::pin(self.writer.chunk_write(owner, data))).await;
        Self::note(&self.health, self.node, written)
    }

    async fn bytes_write(&mut self, data: Bytes) -> Result<(), Error> {
        self.rates.take(self.node, data.len() as u64);
        let written = in_time(LONG, Box::pin(self.writer.bytes_write(data))).await;
        Self::note(&self.health, self.node, written)
    }

    async fn close(self) -> Result<u64, Error> {
        Self::note(&self.health, self.node, in_time(LONG, Box::pin(self.writer.close())).await)
    }
}

/// How long a node is left alone at first.
const FIRST_WAIT: Duration = Duration::from_secs(60);
/// How long it is after it has failed again and again.
const MAX_WAIT: Duration = Duration::from_secs(16 * 60);
/// How many calls in a row must fail. A single one may be bad luck.
const CALLS: u32 = 2;

/// What a call wants from a node. A disk can fail to write, and still read. One that is full
/// takes nothing more until something is deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Purpose {
    Read,
    Write,
    Delete,
}

/// How a call to a node went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Works,
    Failed,
    /// Nobody can tell.
    Unknown,
    /// It has cost much time, so the next one should not do so, too.
    Costly,
}

#[derive(Clone, Copy, Debug)]
struct Trouble {
    /// How many calls have failed in a row.
    calls: u32,
    /// How long to leave the node alone.
    wait: Duration,
    /// Until when.
    until: Option<Instant>,
}

/// Remembers which nodes have failed. Each is tried again after some minutes, and forgotten
/// about once it works.
#[derive(Debug, Default)]
pub(crate) struct Health(RefCell<HashMap<(NodeId, Purpose), Trouble>>);

impl Health {
    pub(crate) fn note(&self, node: NodeId, purpose: Purpose, outcome: Outcome) {
        let mut troubles = self.0.borrow_mut();
        let calls = match outcome {
            Outcome::Works => {
                troubles.remove(&(node, purpose));
                return;
            }
            Outcome::Unknown => return,
            Outcome::Failed => 1,
            Outcome::Costly => CALLS,
        };
        let new = Trouble { calls: 0, wait: FIRST_WAIT, until: None };
        let trouble = troubles.entry((node, purpose)).or_insert(new);
        trouble.calls += calls;
        // Those that were under way when it began to fail tell nothing new
        if trouble.calls < CALLS || trouble.until.is_some_and(|until| until > Instant::now()) {
            return;
        }
        if trouble.until.is_some() {
            trouble.wait = MAX_WAIT.min(trouble.wait * 2);
        }
        trouble.until = Some(Instant::now() + trouble.wait);
        tracing::warn!(%node, ?purpose, wait = ?trouble.wait, "a node fails, and is left alone for a while");
    }

    /// Whether it makes sense to ask a node now.
    pub(crate) fn is_good(&self, node: NodeId, purpose: Purpose) -> bool {
        let troubles = self.0.borrow();
        let until = troubles.get(&(node, purpose)).and_then(|trouble| trouble.until);
        until.is_none_or(|until| until <= Instant::now())
    }
}

#[cfg(all(test, compio_sim))]
#[path = "tests/watched.rs"]
mod tests;
