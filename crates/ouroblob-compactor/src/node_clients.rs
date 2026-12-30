use std::cell::RefCell;
use std::collections::HashMap;
use std::time::Duration;

use compio::time::timeout;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use ouroblob_meta::Cluster;
use ouroblob_meta::NodeRecord;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_types::NodeId;

use crate::Error;
use crate::VolumeKey;

/// How long a node may take for the next message.
const PATIENCE: Duration = Duration::from_secs(60);
/// How long a node may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Finds nodes, and keeps a connection to each address that was used.
#[derive(Debug)]
pub(crate) struct NodeClients<K> {
    cluster: K,
    channels: RefCell<HashMap<String, Channel>>,
}

impl<K: Cluster> NodeClients<K> {
    pub(crate) fn new(cluster: K) -> Self {
        Self { cluster, channels: RefCell::default() }
    }

    /// Returns a client of what the node with a volume does for users.
    pub(crate) async fn users_of(&self, volume: VolumeKey) -> Result<OuroblobClient<Channel>, Error> {
        self.users(self.owner(volume).await?).await
    }

    /// Returns a client of what a node does for users.
    pub(crate) async fn users(&self, node: NodeId) -> Result<OuroblobClient<Channel>, Error> {
        let channel = self.channel(&self.record(node).await?.data_address)?;
        Ok(OuroblobClient::new(channel).max_decoding_message_size(MAX_MESSAGE))
    }

    /// Returns a client of what the node with a volume does for others.
    pub(crate) async fn replica_of(&self, volume: VolumeKey) -> Result<ReplicaClient<Channel>, Error> {
        self.replica(self.owner(volume).await?).await
    }

    /// Returns a client of what a node does for others.
    pub(crate) async fn replica(&self, node: NodeId) -> Result<ReplicaClient<Channel>, Error> {
        let channel = self.channel(&self.record(node).await?.replica_address)?;
        Ok(ReplicaClient::new(channel).max_decoding_message_size(MAX_MESSAGE))
    }

    async fn owner(&self, volume: VolumeKey) -> Result<NodeId, Error> {
        let owner = self.cluster.shelf_owner(volume.shelf).await.map_err(Error::Cluster)?;
        owner.ok_or(Error::Away(volume))
    }

    async fn record(&self, id: NodeId) -> Result<NodeRecord, Error> {
        let nodes = self.cluster.node_list().await.map_err(Error::Cluster)?;
        let node = nodes.into_iter().find(|node| node.id == id);
        node.map(|node| node.record).ok_or_else(|| Error::Node(format!("node {id} doesn't run")))
    }

    fn channel(&self, address: &str) -> Result<Channel, Error> {
        let mut channels = self.channels.borrow_mut();
        if let Some(channel) = channels.get(address) {
            return Ok(channel.clone());
        }
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .map_err(|error| Error::Node(format!("wrong address {address:?}: {error}")))?;
        // Nodes are reached directly, whatever the environment says
        let channel =
            endpoint.connect_timeout(CONNECT_TIMEOUT).max_frame_size(MAX_FRAME).proxy(None).connect_lazy();
        channels.insert(address.to_owned(), channel.clone());
        Ok(channel)
    }
}

/// Waits for the next message of a node, but not forever.
pub(crate) async fn in_time<T>(answer: impl Future<Output = Result<T, Status>>) -> Result<T, Error> {
    let too_slow = |_| Err(Status::deadline_exceeded("no answer"));
    let answer = timeout(PATIENCE, answer).await.unwrap_or_else(too_slow);
    answer.map_err(|status| Error::Node(status.to_string()))
}

/// Like [`in_time`], but tells when a volume, or what should be in it, isn't what it was. To
/// try again doesn't help then.
pub(crate) async fn in_volume<T>(
    volume: VolumeKey,
    answer: impl Future<Output = Result<T, Status>>,
) -> Result<T, Error> {
    let too_slow = |_| Err(Status::deadline_exceeded("no answer"));
    timeout(PATIENCE, answer).await.unwrap_or_else(too_slow).map_err(|status| match status.code() {
        Code::DataLoss | Code::NotFound => Error::Damaged { volume, reason: status.to_string() },
        _ => Error::Node(status.to_string()),
    })
}
