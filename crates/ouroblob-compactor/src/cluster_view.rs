use std::collections::BTreeMap;

use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

/// The nodes and shelves as they were when a round began.
#[derive(Clone, Debug, Default)]
pub(crate) struct ClusterView {
    pub(crate) nodes: Vec<Node>,
    /// The shelves that a live node has, with their nodes.
    pub(crate) shelves: BTreeMap<ShelfId, NodeId>,
}

impl ClusterView {
    pub(crate) async fn read(cluster: &impl Cluster) -> Result<Self, Error> {
        let nodes = cluster.node_list().await?;
        let shelves = cluster.shelf_list().await?.into_iter();
        let shelves = shelves.filter(|(_, owner)| nodes.iter().any(|node| node.id == *owner)).collect();
        Ok(Self { nodes, shelves })
    }
}
