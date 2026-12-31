use std::collections::BTreeSet;

use ouroblob_meta::DiskStats;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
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

/// Makes a client that knows these nodes.
fn new(nodes: &[Node]) -> Nodes<MemoryMeta> {
    let known = Nodes::new(MemoryStore::new().connect(), String::new());
    known.list.replace(nodes.to_vec());
    known.rng.replace(fastrand::Rng::with_seed(7));
    known
}

/// Picks nodes for so many copies, many times. Returns the sets that it has picked.
fn picks(nodes: &[Node], copies: usize, failed: &[u64]) -> BTreeSet<BTreeSet<u64>> {
    let nodes = new(nodes);
    failed.iter().for_each(|id| nodes.note(NodeId::new(*id), Health::Failed));
    let mut sets = BTreeSet::new();
    for _ in 0..1000 {
        let mut used = Vec::new();
        while used.len() < copies
            && let Some(node) = nodes.pick(&used, &[])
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
    let nodes = new(&[node(1, "", 100 * GIB), node(2, "", 300 * GIB)]);
    let mut first = 0;
    for _ in 0..10_000 {
        let picked = nodes.pick(&[], &[]).expect("there are some");
        first += u32::from(picked.id.get() == 1);
    }
    assert!((2300..2700).contains(&first), "{first}");
}

#[test]
fn test_a_node_that_is_late_three_times_counts_as_silent() {
    let nodes = new(&[node(1, "", GIB), node(2, "", GIB)]);
    let late = NodeId::new(1);
    for _ in 0..2 {
        nodes.note_late(late);
        assert_eq!(nodes.health(late), Health::Good);
    }
    nodes.note_late(late);
    assert_eq!(nodes.health(late), Health::Silent);
    assert_eq!(nodes.pick(&[], &[]).expect("there is another one").id, NodeId::new(2));
}

#[test]
fn test_two_zones_share_three_copies() {
    let nodes =
        [node(1, "a", GIB), node(2, "a", GIB), node(3, "a", GIB), node(4, "b", GIB), node(5, "b", GIB)];
    let is_shared = |set: &BTreeSet<u64>| (1..=2).contains(&set.iter().filter(|id| **id > 3).count());
    assert!(picks(&nodes, 3, &[]).iter().all(is_shared));
}

#[test]
fn test_the_place_of_a_node_that_has_failed_goes_to_its_zone() {
    let nodes = new(&[node(1, "a", GIB), node(2, "a", GIB), node(3, "b", 9 * GIB), node(4, "b", 9 * GIB)]);
    let (failed, copy) = (NodeId::new(1), NodeId::new(3));
    for _ in 0..100 {
        assert_eq!(nodes.pick(&[copy], &[failed, copy]).expect("there is one").id, NodeId::new(2));
    }
}

#[test]
fn test_a_chunk_has_its_turn_after_those_before_it() {
    let turns = Turns::default();
    // Before anything is confirmed, nobody knows that the node does something
    assert!(!turns.is_waiting(turns.take(), ACK_TIMEOUT));
    // Many that nobody waits for any more don't count
    (0..1000).for_each(|_| _ = turns.take());
    turns.give_up(1000);
    let end = turns.take();
    for confirmed in 1..=18 {
        assert_eq!(turns.is_waiting(end, ACK_TIMEOUT), confirmed > 1, "{confirmed}");
        turns.take();
        turns.confirm();
    }
    assert!(!turns.is_waiting(end, ACK_TIMEOUT), "others are confirmed, but it was forgotten");
    assert!(!turns.is_waiting(turns.take(), Duration::ZERO));
}

#[test]
fn test_room_for_a_chunk_counts_only_if_the_node_has_confirmed_one() {
    const LONG: Duration = Duration::from_secs(10);
    let turns = Turns::default();
    let wait = || turns.idle.set(Instant::now().checked_sub(LONG));
    // It is slow: its first chunk had to wait for room, which counts, but only once
    turns.take();
    wait();
    turns.go();
    assert!(!turns.is_idle(LONG));
    wait();
    turns.go();
    assert!(turns.is_idle(LONG));
    // After each that it confirms, it does again
    turns.take();
    turns.confirm();
    assert!(!turns.is_idle(LONG));
    wait();
    turns.go();
    assert!(!turns.is_idle(LONG));
    // Its disk begins to hang right after it has confirmed one
    turns.take();
    turns.confirm();
    wait();
    turns.give_up_on_node();
    turns.go();
    turns.give_up(1);
    turns.take();
    assert!(turns.is_idle(LONG));
    turns.confirm();
    assert!(!turns.is_idle(LONG));
}

#[test]
fn test_it_tells_when_too_few_nodes_have_room() {
    let mut nodes = [node(1, "", GIB), node(2, "", GIB), node(3, "", GIB)];
    let mut is_full = Vec::new();
    for index in 0..3 {
        is_full.push(new(&nodes).are_full(2));
        nodes[index].stats.as_mut().expect("it has some").ssd.writable = 0;
    }
    is_full.push(new(&nodes).are_full(2));
    assert_eq!(is_full, [false, false, true, true]);
    // Those whose disks have failed would not help if they had room
    nodes[0].stats = Some(NodeStats::default());
    nodes[1].stats = None;
    assert!(!new(&nodes).are_full(2));
}
