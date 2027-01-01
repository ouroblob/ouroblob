use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::pending;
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
use ouroblob_proto::MAX_SMALL;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::exchange::Failed;
use crate::exchange::MAX_TURN;
use crate::exchange::Turn;
use crate::nodes::ACK_TIMEOUT;
use crate::nodes::Health;
use crate::nodes::NodeClient;
use crate::nodes::Nodes;
use crate::nodes::Turns;
use crate::objects::Error;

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
/// A node says at once that it has too much to do for a small chunk. How long to wait before it is
/// asked again, at first and at most.
const BUSY: [Duration; 2] = [Duration::from_millis(50), Duration::from_millis(500)];
/// How long to ask it before a majority has the chunk.
const WAIT_FOR_ROOM: Duration = Duration::from_secs(20);
/// With so many chunks to do, a node is too far behind the others, unless it goes on.
const MAX_BEHIND: usize = 16;
/// If a node doesn't go on for so long, its last copies give way when others need the memory.
const STUCK: Duration = Duration::from_secs(10);
/// How often to look for that. Not as long as [`LATE`], which would always come first.
const LOOK_FOR_STUCK: Duration = Duration::from_millis(500);

/// For how long a stream gets new chunks. Nodes end connections after about an hour, and what is
/// still going on there 10 minutes later.
const STREAM_AGE: Duration = Duration::from_secs(5 * 60);
/// How long a node may take for a chunk while it only confirms small ones, which its disks may
/// write first.
const MAX_BEHIND_SMALL: Duration = Duration::from_secs(60);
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

    /// Lets go of the chunks for which nobody waits any more, and ends the streams that have
    /// no others.
    fn let_go(&self) {
        self.streams.borrow_mut().retain(|(_, stream)| {
            stream.state.let_go();
            let waiting = stream.state.waiting.borrow();
            waiting.is_empty() || waiting.iter().any(|chunk| !chunk.confirmed.is_canceled())
        });
    }

    /// Writes a chunk. Adds the places of the copies to `offsets` as they are confirmed,
    /// and tells `stored` when a majority of the nodes has it, or that it fails. If all of
    /// these are in one zone, it waits a moment for a copy in another one that is on its way.
    ///
    /// Before that, each node that fails is replaced by another one, if there is one. Then
    /// it goes on until all copies are there, but replaces only one more node: one that
    /// fails, or that takes much longer than the majority. It ends without them when
    /// their memory `is_wanted`, and the nodes that still have to store it don't
    /// go on.
    ///
    /// A small one is sent with others, over the [`Exchange`](crate::exchange::Exchange) of each
    /// node, and any other one over a stream of its own. So is a small one for a node that only
    /// knows those.
    pub(crate) async fn write(
        &self,
        request: WriteRequest,
        offsets: &RefCell<Vec<Offset>>,
        stored: impl FnOnce(Result<(), Error>),
        is_wanted: impl Fn() -> bool,
    ) {
        if let Err(error) = self.nodes.refresh().await {
            return stored(Err(error.into()));
        }
        let needed = self.count / 2 + 1;
        let confirmed = || offsets.borrow().len();
        // The nodes that were tried, those that have it, and the streams that haven't answered yet
        let (mut used, mut stored_on, mut waiting) = (Vec::new(), Vec::new(), Vec::<(u64, NodeId)>::new());
        // Also if nobody waits for this one any more. Those who wait for the nodes go first
        let _let_go = LetGo(self);
        let mut writes = FuturesUnordered::new();
        let mut reason = None;
        let mut stored = Some(stored);
        let mut has_spare = true;
        // Those over an exchange, and the nodes that had too much to do for it
        let is_small = request.data.len() <= MAX_SMALL;
        let (mut small, mut busy, mut pause) = (Vec::<Small>::new(), Vec::new(), BUSY[0]);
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
                        // It was only old
                        Some(failure)
                            if failure.code() == Code::Cancelled
                                && stream.state.opened.elapsed() >= STREAM_AGE =>
                        {
                            return false;
                        }
                        Some(failure) if failure.code() == Code::DeadlineExceeded => Health::Silent,
                        // It has much to do, and nothing is wrong with it
                        Some(failure) if failure.code() == Code::Aborted => return false,
                        Some(_) => Health::Failed,
                        None if stream.state.waiting.borrow().len() >= MAX_BEHIND
                            && stream.state.turns.is_idle(STUCK) =>
                        {
                            Health::Silent
                        }
                        None => return true,
                    };
                    self.nodes.note(stream.node, health);
                    false
                });
                let is_young = |stream: &NodeStream| stream.state.opened.elapsed() < STREAM_AGE;
                let open = streams
                    .iter()
                    .position(|(_, stream)| !is_small && !used.contains(&stream.node) && is_young(stream));
                let index = match open {
                    Some(index) => index,
                    None => {
                        let copies = stored_on.iter().copied().chain(waiting.iter().map(|(_, node)| *node));
                        let copies: Vec<_> = copies.collect();
                        let mut node = self.nodes.pick(&copies, &used);
                        // Only once no other one is left
                        let patience = if stored.is_some() { WAIT_FOR_ROOM } else { PATIENCE };
                        let asks_again = node.is_none() && !busy.is_empty() && started.elapsed() < patience;
                        if asks_again {
                            used.retain(|node| !busy.contains(node));
                            busy.clear();
                            node = self.nodes.pick(&copies, &used);
                        }
                        let Some(node) = node else { break };

                        // Unless it is needed, one that is expected not to answer is no help
                        let is_needed = confirmed() + waiting.len() < needed;
                        if !is_needed && self.nodes.health(node.id) == Health::Silent {
                            break;
                        }
                        let is_there =
                            |(_, stream): &(u64, NodeStream)| stream.node == node.id && is_young(stream);
                        let is_known = !node.exchange.is_unknown();
                        if let Some(index) =
                            streams.iter().position(is_there).filter(|_| !is_small || !is_known)
                        {
                            index
                        } else {
                            self.last_number.set(self.last_number.get() + 1);
                            let number = self.last_number.get();
                            if is_small && is_known {
                                used.push(node.id);
                                waiting.push((number, node.id));
                                let (cancel, cancelled) = oneshot::channel::<()>();
                                let turn = (!asks_again).then(|| node.exchange.turn());
                                small.push(Small { number, turn, _cancel: cancel });
                                let request = request.clone();
                                let wait = asks_again.then_some(pause);
                                if asks_again {
                                    pause = (2 * pause).min(BUSY[1]);
                                }
                                writes.push(Either::Left(async move {
                                    if let Some(wait) = wait {
                                        sleep(wait).await;
                                    }
                                    let (turn, asked) = (node.exchange.turn(), Instant::now());
                                    let turn_end = node.turns.end();
                                    let write = pin!(node.exchange.write(request));
                                    let too_late = pin!(async {
                                        sleep(ACK_TIMEOUT).await;
                                        // The last copy waits as long as the node goes on, with large ones or
                                        // with small ones, as its turn may have begun only now
                                        let is_behind = || {
                                            offsets.borrow().len() >= needed
                                                && asked.elapsed() < MAX_TURN
                                                && (node.turns.is_waiting(turn_end, ACK_TIMEOUT)
                                                    || node.turns.has_small(turn_end, ACK_TIMEOUT))
                                        };
                                        while turn.is_waiting(ACK_TIMEOUT) || is_behind() {
                                            sleep(LOOK_EVERY).await;
                                        }
                                    });
                                    let written = match select(write, select(cancelled, too_late)).await {
                                        Either::Left((written, _)) => written,
                                        Either::Right((Either::Left(_), _)) => {
                                            Err(Failed::Broken(Status::cancelled("it was dropped")))
                                        }
                                        Either::Right((Either::Right(_), _)) => Err(Failed::Refused(
                                            Status::deadline_exceeded("the node doesn't answer"),
                                        )),
                                    };
                                    if written.is_ok() {
                                        node.turns.note_small();
                                    }
                                    (number, written)
                                }));
                                continue;
                            }
                            streams.push((number, NodeStream::open(node)));
                            streams.len() - 1
                        }
                    }
                };
                let (number, stream) = &streams[index];
                used.push(stream.node);
                waiting.push((*number, stream.node));
                let (number, state) = (*number, stream.state.clone());
                let (confirmed, receiver) = oneshot::channel();
                let turn_end = state.turns.take();
                state.waiting.borrow_mut().push_back(Waiting {
                    request: Some(request.clone()),
                    confirmed,
                    turn_end,
                    since: Instant::now(),
                    sign: None,
                });
                // If nobody takes it any more, the stream fails, which tells the one who waits
                let _ = stream.requests.unbounded_send(());
                writes.push(Either::Right(async move {
                    let failure = || state.failure.borrow().clone();
                    let dropped = || Status::cancelled("it was dropped");
                    let failed = |_| Failed::Broken(failure().unwrap_or_else(dropped));
                    (number, receiver.await.map_err(failed))
                }));
            }
            let is_open = |number: &u64| waiting.iter().any(|(other, _)| other == number);
            // An answer that comes just in time counts. `timeout` would look at the two in a
            // random order, which a simulation can't repeat.
            let next = if stored.is_some()
                && let Some(since) = enough_since
            {
                let sleep = pin!(sleep(ZONE_WAIT.saturating_sub(since.elapsed())));
                match select(writes.next(), sleep).await {
                    Either::Left((next, _)) => next,
                    Either::Right(_) => {
                        waiting.iter().for_each(|(_, node)| self.nodes.note_far(*node));
                        _ = stored.take().map(|stored| stored(Ok(())));
                        continue;
                    }
                }
            } else if stored.is_some() {
                writes.next().await
            } else {
                let late =
                    pin!(async move { if has_spare { sleep(late_after).await } else { pending().await } });
                // They take little, and are asked for again and again
                let has_small = !small.is_empty();
                let waits_for_small =
                    || has_small && enough_since.is_none_or(|since| since.elapsed() < STUCK);
                let give_way = pin!(async {
                    loop {
                        sleep(LOOK_FOR_STUCK).await;
                        let streams = self.streams.borrow();
                        let mut last = streams.iter().filter(|(number, _)| is_open(number));
                        if is_wanted()
                            && !waits_for_small()
                            && last.all(|(_, stream)| stream.state.turns.is_idle(STUCK))
                        {
                            break;
                        }
                    }
                });
                match select(writes.next(), select(late, give_way)).await {
                    Either::Left((next, _)) => next,
                    Either::Right((Either::Right(_), _)) => {
                        let streams = self.streams.borrow();
                        for (_, stream) in streams.iter().filter(|(number, _)| is_open(number)) {
                            self.nodes.note_stuck(stream.node, &stream.state.turns);
                        }
                        break;
                    }
                    Either::Right((Either::Left(_), _)) => {
                        let mut streams = self.streams.borrow_mut();
                        // One that is busy with what came before isn't late, and a copy elsewhere
                        // would only be more work for all
                        let late = streams
                            .iter()
                            .filter(|(number, stream)| is_open(number) && !stream.state.goes_on(late_after));
                        let late = late.map(|(number, _)| number);
                        // One that was too busy a moment ago isn't late
                        let is_late = |small: &&Small| {
                            small.turn.as_ref().is_some_and(|turn| !turn.is_waiting(late_after))
                        };
                        let late_small = small.iter().filter(is_late).map(|small| &small.number);
                        let late: Vec<_> = late.chain(late_small).copied().collect();
                        if late.is_empty() {
                            continue;
                        }
                        // It may still answer, if no other one can take its place
                        let other = self.nodes.pick(&stored_on, &used);
                        has_spare = other.is_some_and(|node| self.nodes.health(node.id) == Health::Good);
                        if has_spare {
                            // Its write fails now
                            for (_, node) in waiting.iter().filter(|(number, _)| late.contains(number)) {
                                self.nodes.note_late(*node);
                            }
                            streams.retain(|(number, _)| !late.contains(number));
                            small.retain(|small| !late.contains(&small.number));
                        }
                        continue;
                    }
                }
            };
            let Some((number, result)) = next else { break };
            let index = waiting.iter().position(|(other, _)| *other == number);
            let (_, node) = waiting.remove(index.expect("each answers once"));
            small.retain(|small| small.number != number);
            // The other failures are noted already
            let is_refused = matches!(result, Err(Failed::Refused(_)));
            match result {
                Ok(offset) => {
                    offsets.borrow_mut().push(offset);
                    stored_on.push(node);
                }
                Err(Failed::Unknown) => {
                    // Now it is known to be an older one, and gets it over a stream
                    used.retain(|other| *other != node);
                    has_spare = true;
                }
                Err(Failed::Refused(status) | Failed::Broken(status)) => {
                    match status.code() {
                        _ if !is_refused => {}
                        Code::Aborted => {
                            busy.push(node);
                            has_spare = true;
                        }
                        Code::DeadlineExceeded => self.nodes.note_small(node, Health::Silent),
                        _ => self.nodes.note_small(node, Health::Failed),
                    }
                    // The last copies have time, and are more work later. Others hear of it
                    let is_busy = status.code() == Code::Aborted && !is_refused;
                    if stored.is_none() && is_busy && started.elapsed() < PATIENCE {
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
                stored(Ok(()));
            }
        }
        if let Some(stored) = stored {
            let is_busy = |status: &Status| status.code() == Code::Aborted;
            let error = match reason {
                // They won't have room soon, however busy they are
                _ if self.nodes.are_full(needed) => Error::Full,
                Some(status) if is_busy(&status) => Error::Busy,
                reason => Error::NotStored { confirmed: confirmed(), needed, reason },
            };
            stored(Err(error));
        }
    }
}

/// A write over the exchange of a node.
struct Small {
    number: u64,
    /// None if the node had too much to do a moment ago, and is asked again.
    turn: Option<Turn>,
    /// Cancels it if this is dropped.
    _cancel: oneshot::Sender<()>,
}

/// Lets go of the chunks that nobody waits for any more, once it is dropped.
struct LetGo<'a, K: Cluster>(&'a Copies<K>);

impl<K: Cluster> Drop for LetGo<'_, K> {
    fn drop(&mut self) {
        self.0.let_go();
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
    /// Tells the stream that there is another chunk.
    requests: mpsc::UnboundedSender<()>,
    state: Rc<StreamState>,
    task: Option<JoinHandle<()>>,
}

#[derive(Debug)]
struct StreamState {
    opened: Instant,
    /// The chunks that are not confirmed.
    waiting: RefCell<VecDeque<Waiting>>,
    /// How many of them were sent.
    sent: Cell<usize>,
    /// Whether the next one was announced.
    announced: Cell<bool>,
    turns: Rc<Turns>,
    /// When the node has confirmed a chunk of this stream last.
    confirmed: Cell<Option<Instant>>,
    dropped: Cell<Option<Instant>>,
    failure: RefCell<Option<Status>>,
}

/// A chunk that a node hasn't confirmed yet.
#[derive(Debug)]
struct Waiting {
    /// Until it is sent, or nobody waits for it any more.
    request: Option<WriteRequest>,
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

    /// Whether the node may be busy with small chunks before the first one that isn't confirmed, which
    /// has `waited` for so long.
    fn is_behind_small(&self, waited: Duration) -> bool {
        let waiting = self.waiting.borrow();
        let has_small = |chunk: &Waiting| self.turns.has_small(chunk.turn_end, ACK_TIMEOUT);
        waited < MAX_BEHIND_SMALL && waiting.front().is_some_and(has_small)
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
                self.turns.go();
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

    /// Lets go of the chunks that nobody waits for, unless they are sent.
    fn let_go(&self) {
        let mut waiting = self.waiting.borrow_mut();
        let sent = self.sent.get();
        // The node still answers for the one that was announced
        if self.announced.get()
            && let Some(chunk) = waiting.get_mut(sent)
            && chunk.confirmed.is_canceled()
        {
            chunk.request = None;
        }
        let first = (sent + usize::from(self.announced.get())).min(waiting.len());
        let mut left = waiting.split_off(first);
        let before = left.len();
        left.retain(|chunk| !chunk.confirmed.is_canceled());
        self.turns.give_up(before - left.len());
        waiting.append(&mut left);
    }

    /// Takes what comes next in the stream, if there is something. `may_go` says whether the
    /// node has room for the one that was announced.
    fn next(&self, may_go: bool) -> Option<WriteRequest> {
        let is_gone = |chunk: &Waiting| chunk.confirmed.is_canceled();
        let sent = self.sent.get();
        let may_go = may_go && !self.waiting.borrow().get(sent).is_none_or(is_gone);
        self.announced.set(false);
        self.let_go();
        let mut waiting = self.waiting.borrow_mut();
        let request = &mut waiting.get_mut(sent)?.request;
        let announced = request.as_ref()?.data.len();
        if announced > ANNOUNCED && !may_go {
            self.announced.set(true);
            // The checksum is wrong for no data, so that a node that doesn't know this refuses it
            return Some(WriteRequest { announced: announced as u64, crc32c: 1, ..WriteRequest::default() });
        }
        self.sent.set(sent + 1);
        request.take()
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
            opened: Instant::now(),
            waiting: RefCell::default(),
            sent: Cell::default(),
            announced: Cell::default(),
            turns: node.turns.clone(),
            confirmed: Cell::default(),
            dropped: Cell::default(),
            failure: RefCell::default(),
        });
        let (requests, receiver) = mpsc::unbounded();
        let (go, gone) = mpsc::unbounded();
        let start = (receiver, gone, state.clone());
        // Before a large chunk, it asks the node, and waits until it may go on
        let messages = stream::unfold(start, async |(mut requests, mut gone, state)| {
            loop {
                let may_go = state.announced.get();
                if may_go {
                    () = gone.next().await?;
                }
                if let Some(request) = state.next(may_go) {
                    return Some((request, (requests, gone, state)));
                }
                () = requests.next().await?;
            }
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
            // Until the node has done nothing for too long although it should, or it is too old and
            // has nothing to do
            let slow = async {
                loop {
                    let first = shared.waiting.borrow().front().map(|chunk| chunk.since);
                    let dropped = shared.dropped.get();
                    let waited = dropped.or(first).map_or(Duration::ZERO, |since| since.elapsed());
                    let goes_on = || shared.goes_on(ACK_TIMEOUT) || shared.is_behind_small(waited);
                    if waited >= ACK_TIMEOUT && (dropped.is_some() || !goes_on()) {
                        shared.turns.give_up_on_node();
                        return Status::deadline_exceeded("the node doesn't answer");
                    }
                    if dropped.or(first).is_none() && shared.opened.elapsed() >= STREAM_AGE {
                        return Status::cancelled("the stream is old");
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
