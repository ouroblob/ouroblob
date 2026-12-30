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
    node_pick(nodes, &used, preferred.map(NodeId::new), 0, &Rates::new(1, 1)).map(NodeId::get)
}

/// Returns how many of 1000 copies go to a node.
fn part(nodes: &[Node], used: &[u64], id: u64, rates: &Rates) -> usize {
    let used: Vec<_> = used.iter().copied().map(NodeId::new).collect();
    let picks = (0..1000).map(|_| node_pick(nodes, &used, None, 0, rates));
    picks.filter(|picked| *picked == Some(NodeId::new(id))).count()
}

#[test]
fn test_a_node_with_more_room_gets_more_unless_it_is_busy() {
    let nodes = [node(1, "a", 91), node(2, "a", 31)];
    let rates = Rates::new(1 << 20, 1 << 20);
    assert!((690..810).contains(&part(&nodes, &[], 1, &rates)));
    rates.take(NodeId::new(1), 100 << 20);
    assert!((500..625).contains(&part(&nodes, &[], 1, &rates)));
}

#[test]
fn test_a_copy_goes_to_another_zone() {
    let nodes = [node(1, "a", 90), node(2, "a", 80), node(3, "b", 10), node(4, "b", 20), node(5, "c", 5)];
    let rates = Rates::new(1, 1);
    assert_eq!(part(&nodes, &[1], 2, &rates), 0);
    assert_eq!(pick(&nodes, &[1, 4], None), Some(5));
    assert_eq!(pick(&nodes, &[1, 4, 5], None), Some(2));
    assert_eq!(pick(&nodes, &[1, 2, 3, 4, 5], None), None);
}

#[test]
fn test_the_preferred_node_is_taken_if_it_can_be() {
    let nodes = [node(1, "a", 90), node(2, "a", 80), node(3, "b", 1)];
    assert_eq!(pick(&nodes, &[1], Some(2)), Some(2));
    assert_eq!(pick(&nodes, &[1], Some(1)), Some(2));
    assert_ne!(pick(&nodes, &[], Some(3)), Some(3), "it has no room");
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
