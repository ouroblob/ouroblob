use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;

use crate::door::Door;
use crate::exchange::Exchange;

/// How old the list of nodes may be.
const LIST_AGE: Duration = Duration::from_secs(3);
/// How old it may be when something is written. A shelf that no node has had for long counts
/// as empty, so nothing more may come to it from those who don't know that.
const MAX_LIST_AGE: Duration = Duration::from_secs(60);
/// How long a node may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a failure of a node is remembered.
const MEMORY: Duration = Duration::from_secs(10);
/// How many answers may be late in that time until no more are expected.
const MAX_LATE: u32 = 3;

/// How long a node may leave a chunk without an answer when it is the turn of that chunk.
pub(crate) const ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// The nodes of the cluster, with a connection to each that is used.
#[derive(Debug)]
pub(crate) struct Nodes<K> {
    cluster: K,
    zone: String,
    list: RefCell<Vec<Node>>,
    listed: Cell<Option<Instant>>,
    /// Why the list can't be read, since it was read last.
    problem: RefCell<Option<String>>,
    /// Since when at least the list was right.
    is_from: Cell<Option<Stopwatch>>,
    connections: RefCell<BTreeMap<String, Connection>>,
    /// Those that are only used to restore chunks.
    replicas: RefCell<BTreeMap<(NodeId, String), ReplicaClient<Channel>>>,
    /// How it knows that they belong to the cluster, and they that it does.
    trust: RefCell<Trust>,
    /// Those that have failed or were late a moment ago.
    failures: Rc<RefCell<BTreeMap<NodeId, Failure>>>,
    /// Those that were waited for in vain, only since they are in another zone.
    far: RefCell<BTreeMap<NodeId, Instant>>,
    /// Where all chunks wait that are written to them: the small ones, and the others.
    pub(crate) doors: [Rc<Door>; 2],
    /// Whether small chunks go over the same calls as large ones, only to compare the two.
    pub(crate) has_no_exchange: Cell<bool>,
    rng: RefCell<fastrand::Rng>,
}

type Connection = (OuroblobClient<Channel>, Rc<Turns>, Exchange);

/// A node that can be called.
#[derive(Clone, Debug)]
pub(crate) struct NodeClient {
    pub(crate) id: NodeId,
    pub(crate) zone: String,
    pub(crate) client: OuroblobClient<Channel>,
    /// Of all chunks that go over this connection.
    pub(crate) turns: Rc<Turns>,
    /// For what is small. It has a connection of its own.
    pub(crate) exchange: Exchange,
}

/// Tells a chunk that waits for its turn from one that a node has forgotten. A node takes
/// the chunks of a connection one after the other, but only about in the order they were
/// sent.
#[derive(Debug, Default)]
pub(crate) struct Turns {
    sent: Cell<u64>,
    /// Those that were confirmed, or that nobody waits for any more.
    done: Cell<u64>,
    /// When the last one was confirmed.
    last: Cell<Option<Instant>>,
    /// When the node has confirmed a small chunk last, over its exchange. Those don't count here: it
    /// only shows that its disks go on.
    last_small: Cell<Option<Instant>>,
    /// Since when the node has confirmed nothing and had room for nothing, although it has
    /// something to do.
    idle: Cell<Option<Instant>>,
    /// Whether that was too long for somebody, and it has confirmed nothing since then.
    is_stuck: Cell<bool>,
    /// Whether it counts if the node has room for a chunk: once after each that it confirms.
    /// If its disk hangs, there is room again when a client gives up, and that says nothing.
    counts_go: Cell<bool>,
}

impl Turns {
    /// Counts one more chunk, and returns after how many of all chunks its turn is over: so
    /// many that all before it are done, even if the node has taken others first.
    pub(crate) fn take(&self) -> u64 {
        let end = self.end();
        if self.sent.get() == self.done.get() && !self.is_stuck.get() {
            self.idle.set(Some(Instant::now()));
            self.counts_go.set(true);
        }
        self.sent.update(|sent| sent + 1);
        end
    }

    /// Returns when the turn of a chunk is over that is sent only now, but counted already.
    pub(crate) fn end(&self) -> u64 {
        self.done.get() + 2 * (self.sent.get() - self.done.get()) + 16
    }

    /// Notes that nobody waits for so many chunks any more, which the node may never confirm.
    pub(crate) fn give_up(&self, chunks: usize) {
        self.done.update(|done| done + chunks as u64);
    }

    /// Notes that the node has confirmed a chunk.
    pub(crate) fn confirm(&self) {
        self.done.update(|done| done + 1);
        self.last.set(Some(Instant::now()));
        self.idle.set(Some(Instant::now()));
        self.is_stuck.set(false);
        self.counts_go.set(true);
    }

    /// Notes that the node has room for a chunk.
    pub(crate) fn go(&self) {
        if self.counts_go.replace(false) {
            self.idle.set(Some(Instant::now()));
        }
    }

    /// Notes that somebody has waited in vain. Only what the node confirms changes that.
    pub(crate) fn give_up_on_node(&self) {
        self.is_stuck.set(true);
        self.counts_go.set(false);
    }

    /// Notes that the node has confirmed a small chunk.
    pub(crate) fn note_small(&self) {
        self.last_small.set(Some(Instant::now()));
    }

    /// Whether the node has confirmed a small chunk in the time of `within`, and not so many others
    /// that it must have forgotten the chunk whose turn is over with `end`.
    pub(crate) fn has_small(&self, end: u64, within: Duration) -> bool {
        self.done.get() < end && self.last_small.get().is_some_and(|last| last.elapsed() < within)
    }

    /// Whether the node has something to do, and has not gone on for so long.
    pub(crate) fn is_idle(&self, within: Duration) -> bool {
        self.idle.get().is_some_and(|since| since.elapsed() >= within)
    }

    /// Whether the node is still busy with others before the chunk whose turn is over with
    /// `end`, and has confirmed one in the time of `within`.
    pub(crate) fn is_waiting(&self, end: u64, within: Duration) -> bool {
        self.done.get() < end && self.last.get().is_some_and(|last| last.elapsed() < within)
    }
}

/// How the last calls to a node went, the best first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Health {
    /// Well, or there was none for a while.
    Good,
    /// One has failed. Another one that fails too doesn't take long.
    Failed,
    /// One had no answer. Another one would only take time.
    Silent,
}

#[derive(Debug)]
struct Failure {
    since: Instant,
    health: Health,
    /// How many answers were late since then.
    late: u32,
}

impl<K: Cluster> Nodes<K> {
    pub(crate) fn new(cluster: K, zone: String) -> Self {
        let seed = RandomState::new().hash_one(());
        Self {
            cluster,
            zone,
            list: RefCell::default(),
            listed: Cell::default(),
            problem: RefCell::default(),
            is_from: Cell::default(),
            connections: RefCell::default(),
            replicas: RefCell::default(),
            trust: RefCell::default(),
            failures: Rc::default(),
            far: RefCell::default(),
            doors: Door::pair(),
            has_no_exchange: Cell::default(),
            rng: RefCell::new(fastrand::Rng::with_seed(seed)),
        }
    }

    /// Trusts the nodes that this trusts, instead of all.
    pub(crate) fn set_trust(&self, trust: Trust) {
        self.trust.replace(trust);
        self.connections.borrow_mut().clear();
        self.replicas.borrow_mut().clear();
    }

    /// Asks for the nodes again if that was a while ago. It goes on with those it knows
    /// while it asks, and if the store fails, but not if they are too old to write to them.
    pub(crate) async fn refresh(&self) -> Result<(), Error> {
        if self.listed.get().is_some_and(|listed| listed.elapsed() < LIST_AGE) {
            return Ok(());
        }
        let is_too_old = self.is_from.get().is_none_or(|from| from.elapsed() > MAX_LIST_AGE);
        if !is_too_old {
            self.listed.set(Some(Instant::now()));
        }
        let began = Stopwatch::start();
        let list = match self.cluster.node_list().await {
            Ok(list) => list,
            Err(error) => {
                // Once, as it asks again every few seconds
                let reason = Some(error.to_string());
                if !self.list.borrow().is_empty() && self.problem.replace(reason.clone()) != reason {
                    tracing::warn!(%error, "goes on with the nodes that it knows, as it can't list them");
                }
                return if is_too_old { Err(error) } else { Ok(()) };
            }
        };
        self.is_from.set(Some(began));
        let is_known = |address: &str| list.iter().any(|node| node.record.data_address == address);
        self.connections.borrow_mut().retain(|address, _| is_known(address));
        self.replicas.borrow_mut().retain(|(id, address), _| {
            list.iter().any(|node| node.id == *id && node.record.replica_address == *address)
        });
        self.list.replace(list);
        self.problem.take();
        self.listed.set(Some(Instant::now()));
        Ok(())
    }

    /// Picks a node for one more copy of a chunk that has copies on some nodes, or will have.
    /// It is none of those, and none that was `tried`.
    ///
    /// It takes one with the best health, and then one in a zone with as few copies as
    /// possible. Of those, one with more free space is more likely.
    pub(crate) fn pick(&self, copies: &[NodeId], tried: &[NodeId]) -> Option<NodeClient> {
        let list = self.list.borrow();
        let free_mib = |node: &Node| {
            let disks = node.stats.map(|stats| [stats.ssd, stats.hdd]);
            let writable = disks.into_iter().flatten().filter(|disks| disks.writable > 0);
            writable.map(|disks| disks.free_bytes >> 20).sum::<u64>()
        };
        let mut used = [copies, tried].concat();
        loop {
            let rank = |node: &Node| {
                let others = list.iter().filter(|other| copies.contains(&other.id));
                let in_zone = others.filter(|other| other.record.zone == node.record.zone).count();
                (self.health(node.id), in_zone)
            };
            let usable = list.iter().filter(|node| {
                !used.contains(&node.id) && !node.record.data_address.is_empty() && free_mib(node) > 0
            });
            let mut ranked: Vec<_> = usable.map(|node| (rank(node), node)).collect();
            let best = ranked.iter().map(|(rank, _)| *rank).min()?;
            ranked.retain(|(rank, _)| *rank == best);
            let mut at = self.rng.borrow_mut().u64(0..ranked.iter().map(|(_, node)| free_mib(node)).sum());
            let (_, picked) = ranked.into_iter().find(|(_, node)| {
                let is_here = at < free_mib(node);
                at = at.saturating_sub(free_mib(node));
                is_here
            })?;
            if let Some(client) = self.client(picked) {
                return Some(client);
            }
            // One without a valid address can't be called
            used.push(picked.id);
        }
    }

    /// Whether to wait for a copy on a node, as it is in another zone than all of the `others`.
    pub(crate) fn is_worth_it(&self, node: NodeId, others: &[NodeId]) -> bool {
        if self.far.borrow().get(&node).is_some_and(|since| since.elapsed() < MEMORY) {
            return false;
        }
        let list = self.list.borrow();
        let zone = |id| list.iter().find(|node| node.id == id).map(|node| &node.record.zone);
        others.iter().all(|other| zone(*other) != zone(node))
    }

    /// Whether fewer nodes than that have room for a chunk, but there would be enough if some
    /// weren't full.
    pub(crate) fn are_full(&self, needed: usize) -> bool {
        let list = self.list.borrow();
        let disks = list.iter().filter_map(|node| node.stats).map(|stats| [stats.ssd, stats.hdd]);
        let (mut writable, mut full) = (0, 0);
        for disks in disks {
            if disks.iter().any(|disks| disks.writable > 0) {
                writable += 1;
            } else if disks.iter().any(|disks| disks.total_bytes > 0) {
                full += 1;
            }
        }
        writable < needed && writable + full >= needed
    }

    /// Finds the nodes that have copies at these offsets now. Those that are likely to
    /// answer come first, then those in the zone of this client, and the others in a
    /// random order.
    pub(crate) async fn copies(&self, offsets: &[Offset]) -> Result<Vec<(NodeClient, Offset)>, Error> {
        let refreshed = self.refresh().await;
        if self.list.borrow().is_empty() {
            refreshed?;
        }
        let owners = join_all(offsets.iter().map(|offset| self.cluster.shelf_owner(offset.shelf))).await;
        let list = self.list.borrow();
        let mut copies = Vec::new();
        let mut failure = None;
        for (owner, offset) in owners.into_iter().zip(offsets) {
            let owner = match owner {
                Ok(Some(owner)) => owner,
                Ok(None) => continue,
                Err(error) => {
                    failure = Some(error);
                    continue;
                }
            };
            let Some(node) = list.iter().find(|node| node.id == owner) else {
                // It is new: ask again the next time
                self.listed.set(None);
                continue;
            };
            if let Some(node) = self.client(node) {
                let is_far = node.zone != self.zone;
                let rank = (self.health(node.id), is_far, self.rng.borrow_mut().u64(..));
                copies.push((rank, (node, *offset)));
            }
        }
        copies.sort_by_key(|(rank, _)| *rank);
        match failure {
            Some(error) if copies.is_empty() => Err(error),
            _ => Ok(copies.into_iter().map(|(_, copy)| copy).collect()),
        }
    }

    /// Returns a client of what the node that has the shelf now does for others.
    pub(crate) async fn replica_of(&self, shelf: ShelfId) -> Option<ReplicaClient<Channel>> {
        let owner = self.cluster.shelf_owner(shelf).await.ok()??;
        let list = self.list.borrow();
        let address = &list.iter().find(|node| node.id == owner)?.record.replica_address;
        let mut replicas = self.replicas.borrow_mut();
        let key = (owner, address.clone());
        if let Some(client) = replicas.get(&key) {
            return Some(client.clone());
        }
        let channel = channel(&self.trust.borrow(), address)?.interceptor(self.trust.borrow().caller(owner));
        let client = ReplicaClient::new(channel).max_decoding_message_size(MAX_MESSAGE);
        replicas.insert(key, client.clone());
        Some(client)
    }

    /// Notes that a call to a node went wrong. The next one makes a new connection.
    pub(crate) fn note(&self, node: NodeId, health: Health) {
        note(&self.failures, node, health);
        self.disconnect(node);
    }

    /// Notes that a small request went wrong. Others go on over the same connection.
    pub(crate) fn note_small(&self, node: NodeId, health: Health) {
        note(&self.failures, node, health);
    }

    /// Notes that a node doesn't go on, so that for a while it only gets chunks that need it.
    /// The next ones don't wait as long for it, unless it goes on.
    pub(crate) fn note_stuck(&self, node: NodeId, turns: &Turns) {
        turns.give_up_on_node();
        let failure = Failure { since: Instant::now(), health: Health::Silent, late: 0 };
        self.failures.borrow_mut().insert(node, failure);
    }

    /// Notes that an answer of a node is late. After a few of them, it counts as silent.
    pub(crate) fn note_late(&self, node: NodeId) {
        let new = Failure { since: Instant::now(), health: Health::Good, late: 0 };
        let mut failures = self.failures.borrow_mut();
        failures.retain(|_, failure| failure.since.elapsed() < MEMORY);
        let failure = failures.entry(node).or_insert(new);
        failure.late += 1;
        if failure.late == MAX_LATE {
            *failure = Failure { since: Instant::now(), health: Health::Silent, late: MAX_LATE };
            self.disconnect(node);
        }
    }

    /// Notes that it took too long to wait for a node in another zone.
    pub(crate) fn note_far(&self, node: NodeId) {
        self.far.borrow_mut().insert(node, Instant::now());
    }

    fn disconnect(&self, node: NodeId) {
        if let Some(node) = self.list.borrow().iter().find(|other| other.id == node) {
            self.connections.borrow_mut().remove(&node.record.data_address);
        }
    }

    pub(crate) fn health(&self, node: NodeId) -> Health {
        match self.failures.borrow().get(&node) {
            Some(failure) if failure.since.elapsed() < MEMORY => failure.health,
            _ => Health::Good,
        }
    }

    /// Returns a client of a node, which connects when it is used first.
    fn client(&self, node: &Node) -> Option<NodeClient> {
        let mut connections = self.connections.borrow_mut();
        let address = &node.record.data_address;
        if !connections.contains_key(address) {
            let client = OuroblobClient::new(channel(&self.trust.borrow(), address)?)
                .max_decoding_message_size(MAX_MESSAGE);
            let (trust, address, failures) =
                (self.trust.borrow().clone(), address.clone(), self.failures.clone());
            let (id, to) = (node.id, address.clone());
            let connect = move || channel(&trust, &to);
            // Once for all requests of a stream
            let broken = move |status: &Status| {
                let is_silent = status.code() == Code::DeadlineExceeded;
                note(&failures, id, if is_silent { Health::Silent } else { Health::Failed });
            };
            let exchange = Exchange::new(connect, broken);
            if self.has_no_exchange.get() {
                exchange.turn_off();
            }
            connections.insert(address, (client, Rc::default(), exchange));
        }
        let (client, turns, exchange) = connections[address].clone();
        Some(NodeClient { id: node.id, zone: node.record.zone.clone(), client, turns, exchange })
    }
}

/// Remembers a failure of a node, and forgets the old ones.
fn note(failures: &RefCell<BTreeMap<NodeId, Failure>>, node: NodeId, health: Health) {
    let mut failures = failures.borrow_mut();
    failures.retain(|_, failure| failure.since.elapsed() < MEMORY);
    failures.insert(node, Failure { since: Instant::now(), health, late: 0 });
}

fn channel(trust: &Trust, address: &str) -> Option<Channel> {
    let endpoint = trust.endpoint(address).ok()?;
    Some(endpoint.connect_timeout(CONNECT_TIMEOUT).max_frame_size(MAX_FRAME).connect_lazy())
}

#[cfg(test)]
#[path = "tests/nodes.rs"]
mod tests;
