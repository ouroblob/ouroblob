use std::collections::BTreeSet;

use ouroblob_meta::DiskStats;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;

use super::*;

const GIB: u64 = 1 << 30;

fn node(id: u64, zone: &str, free_bytes: u64) -> Node {
    let record =
        NodeRecord { data_address: format!("node{id}:1"), zone: zone.into(), ..NodeRecord::default() };
    let ssd = DiskStats { shelves: 1, writable: 1, total_bytes: 1000 * GIB, free_bytes };
    Node { id: NodeId::new(id), record, stats: Some(NodeStats { ssd, ..NodeStats::default() }) }
}

/// Picks nodes for so many copies, many times. Returns the sets that it has picked.
fn picks(nodes: &[Node], copies: usize, failed: &[u64]) -> BTreeSet<BTreeSet<u64>> {
    let mut rng = fastrand::Rng::with_seed(7);
    let mut sets = BTreeSet::new();
    let health = |id: NodeId| if failed.contains(&id.get()) { Health::Failed } else { Health::Good };
    for _ in 0..1000 {
        let mut used = Vec::new();
        while used.len() < copies
            && let Some(node) = node_pick(nodes, &used, health, &mut rng)
        {
            assert!(!used.contains(&node.id), "{} is used twice", node.id);
            used.push(node.id);
        }
        sets.insert(used.into_iter().map(NodeId::get).collect());
    }
    sets
}

fn sets<const N: usize>(sets: [&[u64]; N]) -> BTreeSet<BTreeSet<u64>> {
    sets.into_iter().map(|set| set.iter().copied().collect()).collect()
}

#[test]
fn test_every_copy_is_on_another_node() {
    let nodes = [node(1, "", GIB), node(2, "", GIB), node(3, "", GIB)];
    assert_eq!(picks(&nodes, 2, &[]), sets([&[1, 2], &[1, 3], &[2, 3]]));
    assert_eq!(picks(&nodes, 4, &[]), sets([&[1, 2, 3]]));
    assert_eq!(picks(&[], 1, &[]), sets([&[]]));
}

#[test]
fn test_copies_are_spread_over_zones() {
    let nodes = [node(1, "a", GIB), node(2, "a", 3 * GIB), node(3, "b", GIB), node(4, "b", 3 * GIB)];
    assert_eq!(picks(&nodes, 2, &[]), sets([&[1, 3], &[1, 4], &[2, 3], &[2, 4]]));
    assert_eq!(picks(&nodes, 4, &[]), sets([&[1, 2, 3, 4]]));
}

#[test]
fn test_a_node_that_has_failed_comes_last() {
    let nodes = [node(1, "a", GIB), node(2, "a", GIB), node(3, "b", GIB)];
    assert_eq!(picks(&nodes, 2, &[3]), sets([&[1, 2]]));
    assert_eq!(picks(&nodes, 3, &[3]), sets([&[1, 2, 3]]));
}

#[test]
fn test_a_node_without_room_or_address_is_never_picked() {
    let mut nodes = [node(1, "", 0), node(2, "", GIB), node(3, "", GIB), node(4, "", GIB), node(5, "", GIB)];
    nodes[1].record.data_address.clear();
    nodes[2].stats = None;
    nodes[3].stats.as_mut().expect("it has some").ssd.writable = 0;
    assert_eq!(picks(&nodes, 5, &[]), sets([&[5]]));
}

#[test]
fn test_a_node_with_more_room_is_picked_more_often() {
    let nodes = [node(1, "", 100 * GIB), node(2, "", 300 * GIB)];
    let mut rng = fastrand::Rng::with_seed(7);
    let mut first = 0;
    for _ in 0..10_000 {
        let picked = node_pick(&nodes, &[], |_| Health::Good, &mut rng).expect("there are some");
        first += u32::from(picked.id.get() == 1);
    }
    assert!((2300..2700).contains(&first), "{first}");
}
