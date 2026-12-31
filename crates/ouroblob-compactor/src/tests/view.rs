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

/// Returns where the others are if these nodes have them.
fn others(nodes: &[Node], used: &[u64]) -> Others {
    let mut others = Others::default();
    used.iter().for_each(|id| others.add(nodes, NodeId::new(*id)));
    others
}

fn pick(nodes: &[Node], used: &[u64], preferred: Option<u64>) -> Option<u64> {
    let others = Others { preferred: preferred.map(NodeId::new), ..others(nodes, used) };
    node_pick(nodes, &others, 0, &Rates::new(1, 1)).map(NodeId::get)
}

/// Returns how many of 1000 copies go to a node.
fn part(nodes: &[Node], used: &[u64], id: u64, rates: &Rates) -> usize {
    let others = others(nodes, used);
    let picks = (0..1000).map(|_| node_pick(nodes, &others, 0, rates));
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
    // Then each zone has one, and the one with more room is only more likely
    assert!(matches!(pick(&nodes, &[1, 4, 5], None), Some(2 | 3)));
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
    assert_eq!(pick(&[away, unknown, node(4, "a", 1)], &[], None), None);
}

#[test]
fn test_a_node_that_is_full_for_users_is_taken_only_by_what_frees_space() {
    let mut full = node(3, "a", 5);
    full.stats.as_mut().expect("it has some").ssd.writable = 0;
    let picked = |frees_space: bool| {
        let others = Others { frees_space, ..Others::default() };
        node_pick(std::slice::from_ref(&full), &others, 0, &Rates::new(1, 1))
    };
    assert_eq!((picked(false), picked(true)), (None, Some(NodeId::new(3))));
}

#[test]
fn test_a_copy_that_is_away_still_counts_for_its_zone() {
    let nodes = [node(1, "a", 50), node(2, "b", 50), node(3, "b", 50)];
    let mut others = others(&nodes, &[1]);
    others.zones.push("b".into());
    others.zones.push("a".into());
    let picks = |others: &Others| node_pick(&nodes, others, 0, &Rates::new(1, 1));
    assert_ne!(picks(&others), None);
    others.most = Some(0);
    assert_eq!(picks(&others), None, "each zone has one");
}

#[test]
fn test_the_zone_goes_before_the_preferred_node() {
    let nodes = [node(1, "a", 90), node(2, "a", 80), node(3, "b", 10)];
    assert_eq!(pick(&nodes, &[1], Some(2)), Some(3));
    let none = Others { most: Some(0), ..others(&nodes, &[1, 3]) };
    assert_eq!(node_pick(&nodes, &none, 0, &Rates::new(1, 1)), None, "it would be worse than before");
}

#[test]
fn test_shelves_share_a_node_only_if_it_runs() {
    let shelves = [(1, 1), (2, 2), (3, 2)].map(|(shelf, node)| (ShelfId::new(shelf), NodeId::new(node)));
    let view = ClusterView { shelves: shelves.into(), ..ClusterView::default() };
    let share = |shelves: &[u64]| view.share_node(shelves.iter().copied().map(ShelfId::new));
    assert!(share(&[1, 2, 3]) && share(&[3, 9, 2]));
    // No live node has 8 and 9
    assert!(!share(&[1, 2]) && !share(&[1, 8, 9]) && !share(&[]));
}
