use ouroblob_types::Disk;
use ouroblob_types::Uuid;

use super::*;
use crate::NewShelf;
use crate::NodeRecord;

fn record(id: u64, zone: &str, state: ShelfState) -> ShelfRecord {
    let shelf = NewShelf {
        uuid: Uuid::from_u128(id.into()),
        disk: Disk::Ssd,
        zone: zone.into(),
        capacity_bytes: 1,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    };
    ShelfRecord { id: ShelfId::new(id), state, created_ms: 0, shelf }
}

fn node(id: u64, zone: &str) -> Node {
    Node {
        id: NodeId::new(id),
        record: NodeRecord { zone: zone.into(), ..NodeRecord::default() },
        stats: None,
    }
}

/// Returns the zones of shelves with the numbers from 1 on.
fn zones(of: &[&str]) -> Zones {
    let records = (1..).zip(of).map(|(id, zone)| record(id, zone, ShelfState::Active));
    Zones::new(&records.collect::<Vec<_>>(), &[], &[], &Zones::default())
}

#[test]
fn test_a_shelf_is_in_the_zone_of_its_node() {
    let records = [
        record(1, "old", ShelfState::Active),
        record(2, "b", ShelfState::Draining),
        record(3, "c", ShelfState::Drained),
        record(4, "d", ShelfState::Removed),
    ];
    let (shelf, nodes) = (ShelfId::new(1), [node(7, "new")]);
    let here = Zones::new(&records, &nodes, &[(shelf, NodeId::new(7))], &Zones::default());
    assert_eq!(here.iter().collect::<Vec<_>>(), [(shelf, "new"), (ShelfId::new(2), "b")]);
    let away = Zones::new(&records, &[], &[], &here);
    assert_eq!(away, here, "it is remembered");
    assert_eq!(Zones::new(&records, &[], &[], &Zones::default()).get(shelf), Some("old"));
}

#[test]
fn test_what_a_lost_zone_does() {
    for (of, needed, is_safe) in [
        (&["a", "b", "c"][..], 1, true),
        (&["a", "a", "b"], 1, true),
        (&["a", "a", "a"], 1, false),
        (&["", "", ""], 1, false),
        (&["a"], 1, false),
        (&[], 1, false),
        (&["a", "a", "b", "b", "c", "c"], 4, true),
        (&["a", "a", "a", "b", "b", "c"], 4, false),
        (&["a", "b", "c", "d", "e"], 4, true),
        (&["a", "b", "c", "d"], 4, false),
    ] {
        let shelves = (1..=of.len() as u64).map(ShelfId::new);
        assert_eq!(zones(of).is_safe(shelves, needed), is_safe, "{of:?}");
    }
    let unknown = [1, 2, 3].map(ShelfId::new);
    assert!(!zones(&["a", "a"]).is_safe(unknown, 1), "nobody knows where the last one is");
}
