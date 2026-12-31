//! What every implementation must do. `meta_tests!` runs it on one.

use super::*;
use crate::DiskStats;
use crate::Meta;
use crate::ShelfStats;
use crate::ShelfStatus;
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

pub(crate) async fn test_a_shelf_is_listed_while_a_node_has_it(cluster: &impl TestCluster) {
    let (first, second, client) = (cluster.join().await, cluster.join().await, cluster.join().await);
    let shelves = [(); 3].map(|()| ShelfId::new(cluster.unique()));
    let nodes = [(); 2].map(|()| NodeId::new(cluster.unique()));
    // Other tests may have shelves too
    let list = async || {
        let online = client.shelf_list().await.expect("lists them");
        assert!(online.is_sorted(), "{online:?}");
        online.into_iter().filter(|(shelf, _)| shelves.contains(shelf)).collect::<Vec<_>>()
    };
    assert_eq!(list().await, []);
    let stats = ShelfStats { status: ShelfStatus::Online, total_bytes: 2, free_bytes: 1, volumes: 0 };
    for (meta, shelf, node) in
        [(&first, shelves[0], nodes[0]), (&second, shelves[1], nodes[1]), (&first, shelves[2], nodes[0])]
    {
        meta.shelf_claim(shelf, node).await.expect("claims it");
        meta.shelf_report(shelf, stats).await.expect("has it");
    }
    let mut expected = vec![(shelves[0], nodes[0]), (shelves[1], nodes[1]), (shelves[2], nodes[0])];
    expected.sort_unstable();
    assert_eq!(list().await, expected);
    first.close().await.expect("closes");
    assert_eq!(list().await, [(shelves[1], nodes[1])]);
}

pub(crate) async fn test_how_shelves_are_is_listed_while_a_node_has_them(cluster: &impl TestCluster) {
    let (owner, client) = (cluster.join().await, cluster.join().await);
    let shelves = [(); 2].map(|()| ShelfId::new(cluster.unique()));
    let node = NodeId::new(cluster.unique());
    // Other tests may have shelves too
    let list = async || {
        let online = client.shelf_stats_list().await.expect("lists them");
        online.into_iter().filter(|(shelf, _)| shelves.contains(shelf)).collect::<Vec<_>>()
    };
    for shelf in shelves {
        owner.shelf_claim(shelf, node).await.expect("claims it");
    }
    assert_eq!(list().await, []);
    let stats = ShelfStats { status: ShelfStatus::Full, total_bytes: 2, free_bytes: 1, volumes: 3 };
    owner.shelf_report(shelves[1], stats).await.expect("has it");
    assert_eq!(list().await, [(shelves[1], stats)]);
    owner.close().await.expect("closes");
    assert_eq!(list().await, []);
}

pub(crate) async fn test_what_the_compactor_found_out_stays(cluster: &impl TestCluster) {
    let (compactor, client) = (cluster.join().await, cluster.join().await);
    for checked_ms in [5, 9] {
        let stats = CompactorStats {
            checked_ms,
            chunks_short: 2,
            chunks_failed: 3,
            records_unread: 4,
            keeps_copies: true,
            clocks_apart: true,
            chunks_sharing: 5,
            groups_sharing: 6,
            groups_waiting: 7,
        };
        compactor.compactor_report(stats).await.expect("the store works");
        assert_eq!(client.compactor_stats().await.expect("reads it"), Some(stats));
    }
    compactor.close().await.expect("closes");
    let last = client.compactor_stats().await.expect("reads it");
    assert_eq!(last.map(|stats| stats.checked_ms), Some(9));
}
