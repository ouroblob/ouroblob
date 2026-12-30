//! Records in the store that hold anything.

use bytes::Bytes;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::*;

/// What reading a record may allocate, which is much more than any has.
const MOST_BYTES: usize = 256 << 10;

#[compio::test]
async fn test_no_record_stops_who_reads_it() {
    let shelf = NewShelf {
        uuid: Uuid::from_u128(7),
        disk: Disk::Hdd,
        zone: "a".into(),
        capacity_bytes: 300,
        filesystem: "xfs".into(),
        device: "vda2".into(),
        serial: "s1".into(),
    };
    let record = ShelfRecord { id: ShelfId::new(5), state: ShelfState::Active, created_ms: 6, shelf };
    let node = NodeRecord {
        data_address: "d:1".into(),
        replica_address: "r:2".into(),
        zone: "a".into(),
        version: "v".into(),
        started_ms: 6,
        format: 2,
    };
    let room = DiskStats { shelves: 3, writable: 1, total_bytes: 9, free_bytes: 8 };
    let stats = ShelfStats { status: ShelfStatus::Full, total_bytes: 9, free_bytes: 8, volumes: 7 };
    let node_key = key::node_online(NodeId::new(3));
    let values = [
        (key::SHELF_SEQUENCE.to_owned(), encoding::encode_sequence(ShelfId::new(5))),
        (key::shelf(Uuid::from_u128(7)), encoding::encode_shelf(&record, &[])),
        (key::shelf_online(ShelfId::new(5)), encoding::encode_shelf_online(NodeId::new(3))),
        (key::stats(&key::shelf_online(ShelfId::new(5))), encoding::encode_shelf_stats(stats)),
        (node_key.clone(), encoding::encode_node(node)),
        (key::stats(&node_key), encoding::encode_node_stats(NodeStats { ssd: room, hdd: room })),
        (BUCKET_REPLICAS.key(), b"3".to_vec()),
    ];
    run(MOST_BYTES, async |random: &mut Random| {
        let mut records: Vec<_> = Vec::new();
        for (key, value) in &values {
            let (mut key, mut value) = (key.clone(), value.clone());
            if random.once_in(2) {
                random.damage(&mut value);
            }
            if random.once_in(8) {
                key = random.damage_text(&key, &[":", ":stats", "00000000000000000003"]);
            }
            let version = RecordVersion(random.number() as i64);
            records.push(StoredRecord { key, value: Bytes::from(value), version });
        }
        for StoredRecord { key, value, .. } in &records {
            let uuid = Uuid::from_u128(7);
            if let Ok(shelf) = encoding::decode_shelf(key, uuid, value) {
                let again = encoding::decode_shelf(key, uuid, &encoding::encode_shelf(&shelf, &[]));
                assert_eq!(again.expect("it was just written"), shelf);
            }
            if let Ok(id) = encoding::next_shelf_id(key, Some(value)) {
                assert!(id.get() > 1, "every id is new");
            }
            let _ = encoding::decode_shelf_online(key, value);
            let _ = encoding::read::node(key, value);
            let _ = encoding::read::node_stats(key, value);
            let _ = encoding::decode_shelf_stats(key, value);
            let _ = BUCKET_REPLICAS.decode(Some(value));
            let _ = AUTO_REGISTER_SHELVES.decode(Some(value));
            let _ = encoding::decode_nodes(value);
            let _ = key::online_shelf(key);
        }
        let _ = encoding::decode_shelves_online(&records);
        records.sort_by(|one, other| one.key.cmp(&other.key));
        let _ = encoding::decode_nodes(&encoding::encode_list(records));
    })
    .await;
}
