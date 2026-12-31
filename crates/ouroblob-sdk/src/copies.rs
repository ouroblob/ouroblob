use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::mpsc;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;
use futures_util::stream::FuturesUnordered;
use grpc_compio::Code;
use grpc_compio::Status;
use ouroblob_meta::Cluster;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::Error;
use crate::nodes::ACK_TIMEOUT;
use crate::nodes::Health;
use crate::nodes::NodeClient;
use crate::nodes::Nodes;
use crate::nodes::Turns;

/// Larger chunks than this are only sent once the node says that it has room for them.
const ANNOUNCED: usize = 64 << 10;
/// How long a node counts as there after it has said that it has no room yet, which it says
/// every 3 seconds.
const SIGNED: Duration = Duration::from_secs(4);
/// How long after a majority the other nodes count as late, if the majority was faster than
/// that. Otherwise they have as long as it took.
const LATE: Duration = Duration::from_secs(1);
/// How long to wait for a copy in another zone when there are enough in one.
const ZONE_WAIT: Duration = Duration::from_millis(100);
/// How long to ask a node with too much to do again whether it has room for a last copy.
const PATIENCE: Duration = Duration::from_secs(10 * 60);
/// With so many chunks to do, a node is too far behind the others.
const MAX_BEHIND: usize = 16;

/// How often to look at a chunk that has waited for so long, whether it still has its turn.
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// Writes several copies of chunks, each to another node. It goes on with the same
/// nodes until one fails.
#[derive(Debug)]
pub(crate) struct Copies<K> {
    nodes: Rc<Nodes<K>>,
    count: usize,
    /// They have numbers, as there can be another one to the same node later.
    streams: RefCell<Vec<(u64, NodeStream)>>,
    last_number: Cell<u64>,
}

impl<K: Cluster> Copies<K> {
    pub(crate) fn new(nodes: Rc<Nodes<K>>, count: usize) -> Self {
        Self { nodes, count, streams: RefCell::default(), last_number: Cell::default() }
    }

    /// Writes a chunk. Adds the places of the copies to `offsets` as they are confirmed,
    /// and says in `stored` when a majority of the nodes has it, or that it fails. If all of
    /// these are in one zone, it waits a moment for a copy in another one that is on its way.
    ///
    /// Before that, each node that fails is replaced by another one, if there is one. Then
    /// it goes on until all copies are there, but replaces only one more node: one that
    /// fails, or that takes much longer than the majority.
    pub(crate) async fn write(
        &self,
        request: WriteRequest,
        offsets: &RefCell<Vec<Offset>>,
        stored: oneshot::Sender<Result<(), Error>>,
    ) {
        if let Err(error) = self.nodes.refresh().await {
            return drop(stored.send(Err(error.into())));
        }
        let needed = self.count / 2 + 1;
        let confirmed = || offsets.borrow().len();
        // The nodes that were tried, those that have it, and the streams that haven't answered yet
        let (mut used, mut stored_on, mut waiting) = (Vec::new(), Vec::new(), Vec::<(u64, NodeId)>::new());
        let mut writes = FuturesUnordered::new();
        let mut reason = None;
        let mut stored = Some(stored);
        let mut has_spare = true;
        // When there was a majority
        let mut enough_since = None::<Instant>;
        let started = Instant::now();
        let mut late_after = LATE;
        loop {
            while confirmed() + waiting.len() < self.count && (stored.is_some() || has_spare) {
                has_spare = stored.is_some();
                let mut streams = self.streams.borrow_mut();
                // Lets go of those that have failed, or are far behind the others
                streams.retain(|(_, stream)| {
                    let health = match &*stream.state.failure.borrow() {
                        Some(failure) if failure.code() == Code::DeadlineExceeded => Health::Silent,
                        // It has much to do, and nothing is wrong with it
                        Some(failure) if failure.code() == Code::Aborted => return false,
                        Some(_) => Health::Failed,
                        None if stream.state.waiting.borrow().len() >= MAX_BEHIND => Health::Silent,
                        None => return true,
                    };
                    self.nodes.note(stream.node, health);
                    false
                });
                let open = streams.iter().position(|(_, stream)| !used.contains(&stream.node));
                let index = match open {
                    Some(index) => index,
                    None => {
                        let copies = stored_on.iter().copied().chain(waiting.iter().map(|(_, node)| *node));
                        let Some(node) = self.nodes.pick(&copies.collect::<Vec<_>>(), &used) else { break };
                        // Unless it is needed, one that is expected not to answer is no help
                        let is_needed = confirmed() + waiting.len() < needed;
                        if !is_needed && self.nodes.health(node.id) == Health::Silent {
                            break;
                        }
                        self.last_number.set(self.last_number.get() + 1);
                        streams.push((self.last_number.get(), NodeStream::open(node)));
                        streams.len() - 1
                    }
                };
                let (number, stream) = &streams[index];
                used.push(stream.node);
                waiting.push((*number, stream.node));
                let (number, state) = (*number, stream.state.clone());
                let (confirmed, receiver) = oneshot::channel();
                let turn_end = state.turns.take();
                state.waiting.borrow_mut().push_back(Waiting {
                    confirmed,
                    turn_end,
                    since: Instant::now(),
                    sign: None,
                });
                // If nobody takes it any more, the stream fails, which tells the one who waits
                let _ = stream.requests.unbounded_send(request.clone());
                writes.push(async move {
                    let failure = || state.failure.borrow().clone();
                    let dropped = || Status::cancelled("it was dropped");
                    (number, receiver.await.map_err(|_| failure().unwrap_or_else(dropped)))
                });
            }
            let next = if stored.is_some()
                && let Some(since) = enough_since
            {
                // An answer that comes just in time counts. `timeout` would look at the two in a
                // random order, which a simulation can't repeat.
                let left = ZONE_WAIT.saturating_sub(since.elapsed());
                match select(writes.next(), pin!(sleep(left))).await {
                    Either::Left((next, _)) => next,
                    Either::Right(_) => {
                        waiting.iter().for_each(|(_, node)| self.nodes.note_far(*node));
                        _ = stored.take().map(|stored| stored.send(Ok(())));
                        continue;
                    }
                }
            } else if stored.is_some() || !has_spare {
                writes.next().await
            } else {
                match select(writes.next(), pin!(sleep(late_after))).await {
                    Either::Left((next, _)) => next,
                    Either::Right(_) => {
                        let mut streams = self.streams.borrow_mut();
                        // One that is busy with what came before isn't late, and a copy elsewhere
                        // would only be more work for all
                        let is_late = |(number, stream): &&(u64, NodeStream)| {
                            let is_waiting = waiting.iter().any(|(other, _)| other == number);
                            is_waiting && !stream.state.goes_on(late_after)
                        };
                        let late: Vec<_> =
                            streams.iter().filter(is_late).map(|(number, _)| *number).collect();
                        if late.is_empty() {
                            continue;
                        }
                        let nodes = waiting.iter().filter(|(number, _)| late.contains(number));
                        nodes.for_each(|(_, node)| self.nodes.note_late(*node));
                        // It may still answer, if no other one can take its place
                        let other = self.nodes.pick(&stored_on, &used);
                        has_spare = other.is_some_and(|node| self.nodes.health(node.id) == Health::Good);
                        if has_spare {
                            // Its write fails now
                            streams.retain(|(number, _)| !late.contains(number));
                        }
                        continue;
                    }
                }
            };
            let Some((number, result)) = next else { break };
            let index = waiting.iter().position(|(other, _)| *other == number);
            let (_, node) = waiting.remove(index.expect("each answers once"));
            match result {
                Ok(offset) => {
                    offsets.borrow_mut().push(offset);
                    stored_on.push(node);
                }
                Err(status) => {
                    // The last copies have time, and are more work later. Others hear of it
                    if stored.is_none() && status.code() == Code::Aborted && started.elapsed() < PATIENCE {
                        used.retain(|other| *other != node);
                        has_spare = true;
                    }
                    reason = Some(status);
                }
            }
            if confirmed() >= needed && enough_since.is_none() {
                enough_since = Some(Instant::now());
                late_after = started.elapsed().clamp(LATE, ACK_TIMEOUT);
            }
            let is_awaited = |(_, node): &(u64, NodeId)| self.nodes.is_worth_it(*node, &stored_on);
            if confirmed() >= needed
                && !waiting.iter().any(is_awaited)
                && let Some(stored) = stored.take()
            {
                // It is fine if nobody waits for it any more
                _ = stored.send(Ok(()));
            }
        }
        if let Some(stored) = stored {
            let is_busy = reason.as_ref().is_some_and(|reason: &Status| reason.code() == Code::Aborted);
            let error = Error::NotStored { confirmed: confirmed(), needed, reason };
            _ = stored.send(Err(if is_busy { Error::Busy } else { error }));
        }
    }
}

/// A stream of chunks to one node, which confirms them in the same order. Once it has
/// failed, everything that is not confirmed has failed too.
///
/// When it is dropped, it ends in order if everything is confirmed, and otherwise at
/// once.
#[derive(Debug)]
struct NodeStream {
    node: NodeId,
    requests: mpsc::UnboundedSender<WriteRequest>,
    state: Rc<StreamState>,
    task: Option<JoinHandle<()>>,
}

#[derive(Debug)]
struct StreamState {
    /// The chunks that are not confirmed.
    waiting: RefCell<VecDeque<Waiting>>,
    /// How many of them were sent. The next one may only be announced.
    sent: Cell<usize>,
    turns: Rc<Turns>,
    /// When the node has confirmed a chunk of this stream last.
    confirmed: Cell<Option<Instant>>,
    dropped: Cell<Option<Instant>>,
    failure: RefCell<Option<Status>>,
}

/// A chunk that a node hasn't confirmed yet.
#[derive(Debug)]
struct Waiting {
    confirmed: oneshot::Sender<Offset>,
    /// See [`Turns::take`].
    turn_end: u64,
    /// Since when it is up to the node to confirm it, or to let it come.
    since: Instant,
    /// When the node has said last that it has no room for it yet.
    sign: Option<Instant>,
}

impl StreamState {
    /// Whether the node goes on with this stream, or with others until it is the turn of the
    /// first chunk that isn't confirmed.
    fn goes_on(&self, within: Duration) -> bool {
        self.confirmed.get().is_some_and(|last| last.elapsed() < within)
            || self.waiting.borrow().front().is_some_and(|chunk| {
                let is_told = chunk.sign.is_some_and(|last| last.elapsed() < within.max(SIGNED));
                is_told || self.turns.is_waiting(chunk.turn_end, within)
            })
    }

    /// Takes an answer of the node. Returns whether the chunk that was announced may be sent.
    fn answer(&self, ack: WriteAck) -> Result<bool, Status> {
        let mut waiting = self.waiting.borrow_mut();
        let sent = self.sent.get();
        let Some(offset) = ack.offset else {
            let Some(announced) = waiting.get_mut(sent) else {
                return Err(Status::internal("the node has answered what nobody asked"));
            };
            announced.sign = (!ack.go).then(Instant::now);
            if ack.go {
                // It has waited for room until now, and others are before it again
                (announced.since, announced.turn_end) = (Instant::now(), self.turns.end());
            }
            return Ok(ack.go);
        };
        // One that was only announced can't be there
        let Some(chunk) = (if sent > 0 { waiting.pop_front() } else { None }) else {
            return Err(Status::internal("the node has confirmed what it didn't get"));
        };
        self.sent.set(sent - 1);
        self.turns.confirm();
        self.confirmed.set(Some(Instant::now()));
        // It is fine if nobody waits for it any more
        let _ = chunk.confirmed.send(Offset {
            shelf: ShelfId::new(offset.shelf),
            volume: VolumeId::new(offset.volume),
            position: offset.position,
        });
        Ok(false)
    }

    /// Lets go of all chunks that aren't confirmed, and returns whether there were any.
    fn give_up(&self) -> bool {
        self.sent.set(0);
        let chunks = self.waiting.take().len();
        self.turns.give_up(chunks);
        chunks > 0
    }
}

impl NodeStream {
    /// Begins a stream. It is not known yet whether the node can be reached.
    fn open(node: NodeClient) -> Self {
        let state = Rc::new(StreamState {
            waiting: RefCell::default(),
            sent: Cell::default(),
            turns: node.turns.clone(),
            confirmed: Cell::default(),
            dropped: Cell::default(),
            failure: RefCell::default(),
        });
        let (requests, receiver) = mpsc::unbounded();
        let (go, gone) = mpsc::unbounded();
        let start = (receiver, gone, None, state.clone());
        // Before a large chunk, it asks the node, and waits until it may go on
        let messages = stream::unfold(start, async |(mut requests, mut gone, next, state)| {
            let chunk: WriteRequest = match next {
                Some(chunk) => {
                    () = gone.next().await?;
                    chunk
                }
                None => {
                    let chunk: WriteRequest = requests.next().await?;
                    if chunk.data.len() > ANNOUNCED {
                        // The checksum is wrong for no data, so that a node that doesn't know
                        // this refuses it
                        let announced = chunk.data.len() as u64;
                        let request = WriteRequest { announced, crc32c: 1, ..WriteRequest::default() };
                        return Some((request, (requests, gone, Some(chunk), state)));
                    }
                    chunk
                }
            };
            state.sent.update(|sent| sent + 1);
            Some((chunk, (requests, gone, None, state)))
        });
        let id = node.id;
        let shared = state.clone();
        let task = spawn(async move {
            // Sends the chunks, and tells those who wait for them, until it ends
            let acks = async {
                let mut acks = match node.client.write(messages).await {
                    Ok(response) => response.into_inner(),
                    Err(status) => return status,
                };
                loop {
                    let may_go = match acks.message().await {
                        Ok(Some(ack)) => shared.answer(ack),
                        Ok(None) => return Status::unavailable("the node has ended the stream"),
                        Err(status) => return status,
                    };
                    match may_go {
                        Ok(true) => _ = go.unbounded_send(()),
                        Ok(false) => {}
                        Err(status) => return status,
                    }
                }
            };
            // Until the node has done nothing for too long although it should
            let slow = async {
                loop {
                    let first = shared.waiting.borrow().front().map(|chunk| chunk.since);
                    let dropped = shared.dropped.get();
                    let waited = dropped.or(first).map_or(Duration::ZERO, |since| since.elapsed());
                    if waited >= ACK_TIMEOUT && (dropped.is_some() || !shared.goes_on(ACK_TIMEOUT)) {
                        return Status::deadline_exceeded("the node doesn't answer");
                    }
                    // Longer than that, it has to look from time to time
                    sleep(ACK_TIMEOUT.saturating_sub(waited).max(LOOK_EVERY)).await;
                }
            };
            let (Either::Left((failure, _)) | Either::Right((failure, _))) =
                select(pin!(acks), pin!(slow)).await;
            shared.failure.replace(Some(failure));
            shared.give_up();
        });
        Self { node: id, requests, state, task: Some(task) }
    }
}

impl Drop for NodeStream {
    fn drop(&mut self) {
        self.state.dropped.set(Some(Instant::now()));
        // Without requests, the node ends the stream
        self.requests.close_channel();
        let was_waiting = self.state.give_up();
        if let Some(task) = self.task.take()
            && !was_waiting
        {
            task.detach();
        }
    }
}

#[cfg(test)]
#[path = "tests/copies.rs"]
mod tests;
