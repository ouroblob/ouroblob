use super::*;

const KEY: &str = "the:key";
const UUID: Uuid = Uuid::from_u128(7);

fn shelf() -> ShelfRecord {
    ShelfRecord {
        id: ShelfId::new(5),
        state: ShelfState::Active,
        created_ms: 6,
        shelf: NewShelf {
            uuid: UUID,
            disk: Disk::Hdd,
            zone: "a".into(),
            capacity_bytes: 300,
            filesystem: "xfs".into(),
            device: "vda2".into(),
            serial: "s1".into(),
        },
    }
}

fn node() -> NodeRecord {
    NodeRecord {
        data_address: "d:1".into(),
        replica_address: "r:2".into(),
        zone: "a".into(),
        version: "v".into(),
        started_ms: 6,
        format: 2,
    }
}

fn node_stats() -> NodeStats {
    let room = |shelves| DiskStats { shelves, writable: 1, total_bytes: 9, free_bytes: 8 };
    NodeStats { ssd: room(3), hdd: room(2) }
}

fn shelf_stats(status: ShelfStatus) -> ShelfStats {
    ShelfStats { status, total_bytes: 9, free_bytes: 8, volumes: 7 }
}

fn reason(error: Error) -> String {
    match error {
        Error::Invalid { key, reason } => {
            assert_eq!(key, KEY);
            reason
        }
        error => panic!("another error: {error}"),
    }
}

#[test]
fn test_the_bytes_of_the_records_do_not_change() {
    assert_eq!(encode_sequence(ShelfId::new(5)), b"\x08\x05");
    assert_eq!(
        encode_shelf(&shelf(), &[]),
        b"\x08\x05\x10\x02\x18\x02\x22\x01a\x28\xac\x02\x30\x06\x3a\x03xfs\x42\x04vda2\x4a\x02s1"
    );
    assert_eq!(encode_shelf_online(NodeId::new(3)), b"\x08\x03");
    assert_eq!(encode_node(node()), b"\x0a\x03d:1\x12\x03r:2\x1a\x01a\x22\x01v\x28\x06\x30\x02");
    assert_eq!(encode_compactor(), b"\x08\x02");
    // 0.1.0 says nothing
    assert_eq!(read::node(KEY, b"\x22\x050.1.0").expect("a node").format, 1);
    assert_eq!(decode_compactor(KEY, b"").expect("a compactor"), 1);
    assert_eq!(
        encode_node_stats(node_stats()),
        b"\x0a\x08\x08\x03\x10\x01\x18\x09\x20\x08\x12\x08\x08\x02\x10\x01\x18\x09\x20\x08"
    );
    let stats = CompactorStats {
        checked_ms: 1,
        chunks_short: 2,
        chunks_failed: 3,
        records_unread: 4,
        keeps_copies: true,
        clocks_apart: true,
        chunks_sharing: 5,
        groups_sharing: 6,
        groups_waiting: 7,
    };
    assert_eq!(
        encode_compactor_stats(stats),
        b"\x08\x01\x10\x02\x18\x03\x20\x04\x28\x01\x30\x01\x38\x05\x40\x06\x48\x07"
    );
    assert_eq!(decode_compactor_stats(KEY, &encode_compactor_stats(stats)).expect("reads it"), stats);
    assert_eq!(encode_shelf_stats(shelf_stats(ShelfStatus::Full)), b"\x08\x02\x10\x09\x18\x08\x20\x07");
}

#[test]
fn test_records_are_read_as_they_were_written() {
    for state in [
        ShelfState::Registered,
        ShelfState::Active,
        ShelfState::Draining,
        ShelfState::Drained,
        ShelfState::Removed,
    ] {
        let shelf = ShelfRecord { state, ..shelf() };
        assert_eq!(decode_shelf(KEY, UUID, &encode_shelf(&shelf, &[])).expect("a shelf"), shelf);
    }
    assert_eq!(read::node(KEY, &encode_node(node())).expect("a node"), node());
    let stats = encode_node_stats(node_stats());
    assert_eq!(read::node_stats(KEY, &stats).expect("stats"), node_stats());
    for status in [ShelfStatus::Online, ShelfStatus::Full, ShelfStatus::Failing] {
        let stats = shelf_stats(status);
        assert_eq!(decode_shelf_stats(KEY, &encode_shelf_stats(stats)).expect("stats"), stats);
    }
    let online = encode_shelf_online(NodeId::new(3));
    assert_eq!(decode_shelf_online(KEY, &online).expect("a node id"), NodeId::new(3));
}

#[test]
fn test_enum_values_that_are_unknown_or_not_set_are_refused() {
    let good = Shelf { id: 5, disk: 1, state: 1, ..Shelf::default() };
    let read = |shelf: Shelf| decode_shelf(KEY, UUID, &shelf.encode_to_vec());
    read(good.clone()).expect("a good one");
    let refused = |shelf| reason(read(shelf).expect_err("a bad one"));
    assert_eq!(refused(Shelf { disk: 0, ..good.clone() }), "disk type is not set");
    assert_eq!(refused(Shelf { disk: 3, ..good.clone() }), "unknown disk type 3");
    assert_eq!(refused(Shelf { state: 0, ..good.clone() }), "shelf state is not set");
    assert_eq!(refused(Shelf { state: 6, ..good.clone() }), "unknown shelf state 6");
    assert_eq!(refused(Shelf { id: 0, ..good }), "shelf id is not set");

    let refused = |status| {
        let stats = ShelfOnlineStats { status, ..ShelfOnlineStats::default() };
        reason(decode_shelf_stats(KEY, &stats.encode_to_vec()).expect_err("a bad one"))
    };
    assert_eq!(refused(0), "shelf status is not set");
    assert_eq!(refused(4), "unknown shelf status 4");
}

#[test]
fn test_damaged_records_are_refused() {
    let shelf = encode_shelf(&shelf(), &[]);
    reason(decode_shelf(KEY, UUID, &shelf[..shelf.len() - 1]).expect_err("cut off"));
    reason(decode_shelf_online(KEY, b"").expect_err("empty"));
    reason(next_shelf_id(KEY, Some(b"")).expect_err("empty"));
}

#[test]
fn test_shelf_ids_start_at_one_and_run_out() {
    assert_eq!(next_shelf_id(KEY, None).expect("the first"), ShelfId::new(1));
    let after = |id| next_shelf_id(KEY, Some(&encode_sequence(ShelfId::new(id))));
    assert_eq!(after(1).expect("the second"), ShelfId::new(2));
    assert_eq!(reason(after(u64::MAX).expect_err("none left")), "no ids are left");
}
