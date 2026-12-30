//! What every implementation must do. `meta_tests!` runs it on one.

use super::*;
use crate::DiskStats;
use crate::Meta;
use crate::meta::tests::Cluster as TestCluster;
use crate::meta::tests::soon;

pub(crate) async fn test_a_node_is_listed_while_it_lives(cluster: &impl TestCluster) {
    let (first, second, client) = (cluster.join().await, cluster.join().await, cluster.join().await);
    let ids = [NodeId::new(cluster.unique()), NodeId::new(cluster.unique())];
    // Other tests may have nodes too
    let list = async || {
        let nodes = client.node_list().await.expect("lists them");
        assert!(nodes.is_sorted_by_key(|node| node.id));
        nodes.into_iter().filter(|node| ids.contains(&node.id)).collect::<Vec<_>>()
    };
    let node = |id, zone: &str| Node {
        id,
        record: NodeRecord { zone: zone.into(), data_address: "a:1".into(), ..NodeRecord::default() },
        stats: None,
    };
    let mut expected = ids.map(|id| node(id, "a"));
    assert_eq!(list().await, []);
    for (meta, node) in [&first, &second].into_iter().zip(&expected) {
        meta.node_claim(node.id, node.record.clone()).await.expect("claims it");
    }
    soon(async || list().await == expected).await;

    for free_bytes in [2, 1] {
        let stats =
            NodeStats { hdd: DiskStats { free_bytes, ..DiskStats::default() }, ..NodeStats::default() };
        second.node_report(ids[1], stats).await.expect("has it");
        expected[1].stats = Some(stats);
        soon(async || list().await == expected).await;
    }
    first.close().await.expect("closes");
    soon(async || list().await == expected[1..]).await;
}

pub(crate) async fn test_the_owner_of_a_shelf_is_known_while_it_has_it(cluster: &impl TestCluster) {
    let (owner, client) = (cluster.join().await, cluster.join().await);
    let (shelf, node) = (ShelfId::new(cluster.unique()), NodeId::new(cluster.unique()));
    let known = async || client.shelf_owner(shelf).await.expect("looks");
    assert_eq!(known().await, None);
    owner.shelf_claim(shelf, node).await.expect("claims it");
    soon(async || known().await == Some(node)).await;
    owner.shelf_release(shelf).await.expect("gives it up");
    soon(async || known().await.is_none()).await;
}
