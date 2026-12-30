use std::collections::BTreeMap;
use std::rc::Rc;

use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Node;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::Compactor;

/// The nodes and shelves as they were at some time.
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

impl<C, M: Cluster, N> Compactor<C, M, N> {
    /// Returns the nodes and shelves as they were a moment ago.
    pub(crate) fn view(&self) -> Rc<ClusterView> {
        self.view.borrow().clone()
    }

    /// Looks which nodes and shelves there are now.
    pub(crate) async fn look_around(&self) -> Result<(), Error> {
        let view = ClusterView::read(&self.cluster).await?;
        self.shelves.update(&view);
        self.view.replace(Rc::new(view));
        Ok(())
    }
}
