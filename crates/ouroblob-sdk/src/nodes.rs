use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;
use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::health::Failures;
use crate::health::Health;
use crate::picker::node_pick;

/// How old the list of nodes may be.
const LIST_AGE: Duration = Duration::from_secs(3);
/// How long a node may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// The nodes of the cluster, with a connection to each that is used.
#[derive(Debug)]
pub(crate) struct Nodes<K> {
    cluster: K,
    zone: String,
    list: RefCell<Vec<Node>>,
    listed: Cell<Option<Instant>>,
    connections: RefCell<HashMap<String, OuroblobClient<Channel>>>,
    /// Those that are only used to restore chunks.
    replicas: RefCell<HashMap<String, ReplicaClient<Channel>>>,
    failures: Failures,
    rng: RefCell<fastrand::Rng>,
}

/// A node that can be called.
#[derive(Clone, Debug)]
pub(crate) struct NodeClient {
    pub(crate) id: NodeId,
    pub(crate) zone: String,
    pub(crate) client: OuroblobClient<Channel>,
}

impl<K: Cluster> Nodes<K> {
    pub(crate) fn new(cluster: K, zone: String) -> Self {
        let seed = RandomState::new().hash_one(());
        Self {
            cluster,
            zone,
            list: RefCell::default(),
            listed: Cell::default(),
            connections: RefCell::default(),
            replicas: RefCell::default(),
            failures: Failures::default(),
            rng: RefCell::new(fastrand::Rng::with_seed(seed)),
        }
    }

    /// Asks for the nodes again if that was a while ago. It goes on with those it knows
    /// while it asks, and if the store fails.
    pub(crate) async fn refresh(&self) -> Result<(), Error> {
        if self.listed.get().is_some_and(|listed| listed.elapsed() < LIST_AGE) {
            return Ok(());
        }
        let is_first = self.list.borrow().is_empty();
        if !is_first {
            self.listed.set(Some(Instant::now()));
        }
        match self.cluster.node_list().await {
            Ok(list) => {
                self.set_list(list);
                Ok(())
            }
            Err(error) if is_first => Err(error),
            Err(_) => Ok(()),
        }
    }

    fn set_list(&self, list: Vec<Node>) {
        let is_known = |address: &str| list.iter().any(|node| node.record.data_address == address);
        self.connections.borrow_mut().retain(|address, _| is_known(address));
        let is_known = |address: &str| list.iter().any(|node| node.record.replica_address == address);
        self.replicas.borrow_mut().retain(|address, _| is_known(address));
        self.list.replace(list);
        self.listed.set(Some(Instant::now()));
    }

    /// Picks a node for one more copy of a chunk that has copies on `used`.
    pub(crate) fn pick(&self, used: &[NodeId]) -> Option<NodeClient> {
        let list = self.list.borrow();
        let mut rng = self.rng.borrow_mut();
        // One without a valid address can't be called
        let mut used = used.to_vec();
        loop {
            let node = node_pick(&list, &used, |node| self.health(node), &mut rng)?;
            if let Some(client) = self.client(node) {
                return Some(client);
            }
            used.push(node.id);
        }
    }

    /// Finds the nodes that have copies at these offsets now. Those that are likely to
    /// answer come first, then those in the zone of this client, and the others in a
    /// random order.
    pub(crate) async fn copies(&self, offsets: &[Offset]) -> Result<Vec<(NodeClient, Offset)>, Error> {
        self.refresh().await?;
        let found = join_all(offsets.iter().map(|offset| self.find(offset.shelf))).await;
        let mut copies = Vec::new();
        let mut failure = None;
        for (found, offset) in found.into_iter().zip(offsets) {
            match found {
                Ok(Some(node)) => {
                    let is_far = node.zone != self.zone;
                    let rank = (self.health(node.id), is_far, self.rng.borrow_mut().u64(..));
                    copies.push((rank, (node, *offset)));
                }
                Ok(None) => {}
                Err(error) => failure = Some(error),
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
        let address = {
            let list = self.list.borrow();
            list.iter().find(|node| node.id == owner)?.record.replica_address.clone()
        };
        let mut replicas = self.replicas.borrow_mut();
        if !replicas.contains_key(&address) {
            let client = ReplicaClient::new(channel(&address)?).max_decoding_message_size(MAX_MESSAGE);
            replicas.insert(address.clone(), client);
        }
        replicas.get(&address).cloned()
    }

    async fn find(&self, shelf: ShelfId) -> Result<Option<NodeClient>, Error> {
        let Some(owner) = self.cluster.shelf_owner(shelf).await? else { return Ok(None) };
        let node = self.list.borrow().iter().find(|node| node.id == owner).cloned();
        if node.is_none() {
            // It is new: ask again the next time
            self.listed.set(None);
        }
        Ok(node.and_then(|node| self.client(&node)))
    }

    /// Notes that a call to a node went wrong. The next one makes a new connection.
    pub(crate) fn note(&self, node: NodeId, health: Health) {
        self.failures.note(node, health);
        self.disconnect(node);
    }

    /// Notes that an answer of a node is late.
    #[allow(dead_code, reason = "what uses it is still to come")]
    pub(crate) fn note_late(&self, node: NodeId) {
        if self.failures.note_late(node) {
            self.disconnect(node);
        }
    }

    fn disconnect(&self, node: NodeId) {
        if let Some(node) = self.list.borrow().iter().find(|other| other.id == node) {
            self.connections.borrow_mut().remove(&node.record.data_address);
        }
    }

    pub(crate) fn health(&self, node: NodeId) -> Health {
        self.failures.health(node)
    }

    fn client(&self, node: &Node) -> Option<NodeClient> {
        let mut connections = self.connections.borrow_mut();
        let address = &node.record.data_address;
        if !connections.contains_key(address) {
            connections.insert(address.clone(), connect(address)?);
        }
        let client = connections[address].clone();
        Some(NodeClient { id: node.id, zone: node.record.zone.clone(), client })
    }
}

/// Makes a client that connects when it is used first.
fn connect(address: &str) -> Option<OuroblobClient<Channel>> {
    Some(OuroblobClient::new(channel(address)?).max_decoding_message_size(MAX_MESSAGE))
}

fn channel(address: &str) -> Option<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).ok()?;
    // Nodes are reached directly, whatever the environment says
    Some(endpoint.connect_timeout(CONNECT_TIMEOUT).max_frame_size(MAX_FRAME).proxy(None).connect_lazy())
}
