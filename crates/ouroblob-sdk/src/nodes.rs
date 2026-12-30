use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::time::Duration;
use std::time::Instant;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::picker::node_pick;

/// How old the list of nodes may be.
const LIST_AGE: Duration = Duration::from_secs(3);
/// How long a node that has failed is only used if there is no other.
const FAILED: Duration = Duration::from_secs(10);
/// How long a node may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// The nodes of the cluster, with a connection to each that is used.
#[derive(Debug)]
pub(crate) struct Nodes<K> {
    cluster: K,
    list: RefCell<Vec<Node>>,
    listed: Cell<Option<Instant>>,
    connections: RefCell<HashMap<String, OuroblobClient<Channel>>>,
    failed: RefCell<HashMap<NodeId, Instant>>,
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
    pub(crate) fn new(cluster: K) -> Self {
        let seed = RandomState::new().hash_one(());
        Self {
            cluster,
            list: RefCell::default(),
            listed: Cell::default(),
            connections: RefCell::default(),
            failed: RefCell::default(),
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
        self.failed.borrow_mut().retain(|_, since| since.elapsed() < FAILED);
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
            let node = node_pick(&list, &used, |node| self.has_failed(node), &mut rng)?;
            if let Some(client) = self.client(node) {
                return Some(client);
            }
            used.push(node.id);
        }
    }

    /// Finds the node that has the shelf now.
    pub(crate) async fn find(&self, shelf: ShelfId) -> Result<Option<NodeClient>, Error> {
        self.refresh().await?;
        let Some(owner) = self.cluster.shelf_owner(shelf).await? else { return Ok(None) };
        let node = self.list.borrow().iter().find(|node| node.id == owner).cloned();
        if node.is_none() {
            // It is new: ask again the next time
            self.listed.set(None);
        }
        Ok(node.and_then(|node| self.client(&node)))
    }

    /// Notes that a node has failed. The next call to it makes a new connection.
    pub(crate) fn note_failed(&self, node: NodeId) {
        self.failed.borrow_mut().insert(node, Instant::now());
        if let Some(node) = self.list.borrow().iter().find(|other| other.id == node) {
            self.connections.borrow_mut().remove(&node.record.data_address);
        }
    }

    /// Tells whether a node has failed a moment ago.
    pub(crate) fn has_failed(&self, node: NodeId) -> bool {
        self.failed.borrow().get(&node).is_some_and(|since| since.elapsed() < FAILED)
    }

    /// Returns a random number, to put things in a random order.
    pub(crate) fn random(&self) -> u64 {
        self.rng.borrow_mut().u64(..)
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
    let endpoint = Endpoint::from_shared(format!("http://{address}")).ok()?;
    // Nodes are reached directly, whatever the environment says
    let channel = endpoint.connect_timeout(CONNECT_TIMEOUT).proxy(None).connect_lazy();
    Some(OuroblobClient::new(channel).max_decoding_message_size(MAX_MESSAGE))
}
