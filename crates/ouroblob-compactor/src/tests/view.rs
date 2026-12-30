use ouroblob_meta::DiskStats;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;

use super::*;

const GIB: u64 = 1 << 30;

fn node(id: u64, zone: &str, free_gib: u64) -> Node {
    let record = NodeRecord { zone: zone.into(), data_address: "a:1".into(), ..NodeRecord::default() };
    let ssd = DiskStats { shelves: 1, writable: 1, total_bytes: 100 * GIB, free_bytes: free_gib * GIB };
    Node { id: NodeId::new(id), record, stats: Some(NodeStats { ssd, ..NodeStats::default() }) }
}

fn pick(nodes: &[Node], used: &[u64], preferred: Option<u64>) -> Option<u64> {
    let used: Vec<_> = used.iter().copied().map(NodeId::new).collect();
    node_pick(nodes, &used, preferred.map(NodeId::new), 0).map(NodeId::get)
}

#[test]
fn test_a_copy_goes_to_another_zone_and_then_to_the_node_with_the_most_room() {
    let nodes = [node(1, "a", 90), node(2, "a", 80), node(3, "b", 10), node(4, "b", 20), node(5, "c", 5)];
    assert_eq!(pick(&nodes, &[], None), Some(1));
    assert_eq!(pick(&nodes, &[1], None), Some(4));
    assert_eq!(pick(&nodes, &[1, 4], None), Some(5));
    assert_eq!(pick(&nodes, &[1, 4, 5], None), Some(2));
    assert_eq!(pick(&nodes, &[1, 2, 3, 4, 5], None), None);
}

#[test]
fn test_the_preferred_node_is_taken_if_it_can_be() {
    let nodes = [node(1, "a", 90), node(2, "a", 80), node(3, "b", 1)];
    assert_eq!(pick(&nodes, &[1], Some(2)), Some(2));
    assert_eq!(pick(&nodes, &[1], Some(1)), Some(2));
    assert_eq!(pick(&nodes, &[], Some(3)), Some(1), "it has no room");
}

#[test]
fn test_a_node_without_room_or_service_is_never_taken() {
    let mut away = node(1, "a", 90);
    away.record.data_address.clear();
    let mut unknown = node(2, "a", 90);
    unknown.stats = None;
    let mut full = node(3, "a", 90);
    full.stats.as_mut().expect("it has some").ssd.writable = 0;
    assert_eq!(pick(&[away, unknown, full, node(4, "a", 1)], &[], None), None);
}
