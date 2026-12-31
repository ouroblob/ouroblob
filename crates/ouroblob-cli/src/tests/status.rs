use std::net::TcpListener;

use ouroblob_catalog::ArchivePlace;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::GroupVolume;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::RunningCheck;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfStats;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use super::*;

const NOW: u64 = 1_000_000_000_000;
const GIB: u64 = 1 << 30;

/// Starts a node with one shelf, which gets the same number if they start in order.
async fn node(store: &MemoryStore, number: u64, zone: &str, address: &str) -> MemoryMeta {
    let meta = store.connect();
    let shelf = NewShelf {
        uuid: Uuid::from_u128(number.into()),
        disk: Disk::Ssd,
        zone: zone.to_owned(),
        capacity_bytes: 10 * GIB,
        filesystem: "ext4".to_owned(),
        device: "vda2".to_owned(),
        serial: String::new(),
    };
    let shelf = meta.shelf_register(shelf).await.expect("works");
    assert_eq!(shelf.id.get(), number);
    let (from, to) = (ShelfState::Registered, ShelfState::Active);
    meta.shelf_set_state(shelf.shelf.uuid, from, to).await.expect("it is new");
    let record = NodeRecord {
        data_address: address.to_owned(),
        zone: zone.to_owned(),
        version: "0.2.0".to_owned(),
        started_ms: NOW - 90_000_000,
        ..NodeRecord::default()
    };
    meta.node_claim(NodeId::new(number), record).await.expect("it is free");
    meta.shelf_claim(shelf.id, NodeId::new(number)).await.expect("it is free");
    report(&meta, number, ShelfStatus::Online).await;
    meta
}

async fn report(meta: &MemoryMeta, shelf: u64, status: ShelfStatus) {
    let stats = ShelfStats { status, total_bytes: 10 * GIB, free_bytes: 4 * GIB, volumes: 7 };
    meta.shelf_report(ShelfId::new(shelf), stats).await.expect("it has it");
}

async fn look_at(store: &MemoryStore) -> Status {
    let meta = store.connect();
    look(&meta, &MemoryCatalog::new(meta.clone()), NOW).await.expect("the store works")
}

#[compio::test]
async fn test_a_cluster_that_is_fine_has_no_problems() {
    let store = MemoryStore::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let address = listener.local_addr().expect("its address").to_string();
    let first = node(&store, 1, "a", &address).await;
    let _second = node(&store, 2, "b", "").await;
    let stats = CompactorStats { checked_ms: NOW - 60_000, ..CompactorStats::default() };
    first.compactor_report(stats).await.expect("works");
    let found = ShelfCheck { compared: 9, missing: 2, mended: 2, ..ShelfCheck::default() };
    let shelves = [1, 2, 7].map(|shelf| (ShelfId::new(shelf), found)).into();
    let check = RunningCheck { began_ms: NOW - 3_600_000, next: None, shelves };
    MemoryCatalog::new(first.clone()).check_end(&check, NOW).await.expect("works");

    let status = look_at(&store).await;
    assert_eq!(status.problems, [""; 0]);
    let text = status.text(NOW);
    let expected = [
        "2 nodes, 2 of 2 disks work, 8.0 GiB of 20.0 GiB free".to_owned(),
        String::new(),
        format!("NODE  ZONE  {:<width$}  VERSION  UP", "ADDRESS", width = address.len()),
        format!("1     a     {address}  0.2.0    1d 1h"),
        format!("2     b     {:<width$}  0.2.0    1d 1h", "-", width = address.len()),
        String::new(),
        "SHELF  NODE  ZONE  DISK  STATE   FREE     SIZE      VOLUMES  FIRST DEVICE".to_owned(),
        "1      1     a     ssd   online  4.0 GiB  10.0 GiB  7        vda2".to_owned(),
        "2      2     b     ssd   online  4.0 GiB  10.0 GiB  7        vda2".to_owned(),
        String::new(),
        "Copies of chunks: all had enough, 1m ago".to_owned(),
        // Shelf 7 is gone for good
        "Daily check: 4 bad copies, of which 4 are replaced, begun 1h 0m ago".to_owned(),
        "No problems found".to_owned(),
    ];
    assert_eq!(text.lines().collect::<Vec<_>>(), expected);

    let json = serde_json::to_value(&status).expect("it has only texts and numbers");
    assert_eq!(json["shelves"][1]["state"], "online");
    assert_eq!(json["nodes"][0]["answers"], true);
    assert_eq!(json["nodes"][1]["answers"], serde_json::Value::Null);
    assert_eq!(json["free_bytes"], 8 * GIB);
    assert_eq!((&json["check"]["compared"], &json["check"]["bad"]), (&18.into(), &4.into()));
}

#[compio::test]
async fn test_it_tells_that_the_store_has_lost_records() {
    let store = MemoryStore::new();
    let catalog = MemoryCatalog::new(store.connect());
    let is_told =
        async || look_at(&store).await.problems.iter().any(|problem| problem.contains("lost records"));
    assert!(!is_told().await, "nobody has written the guards yet");
    catalog.guards_check().await.expect("works");
    assert!(!is_told().await);
    store.lose_shard("bucket:photos", 4);
    assert!(is_told().await);
    catalog.guards_renew().await.expect("works");
    assert!(!is_told().await);
}

#[compio::test]
async fn test_what_is_wrong_is_a_problem() {
    let store = MemoryStore::new();
    let first = node(&store, 1, "a", "127.0.0.1:1").await;
    let _second = node(&store, 2, "a", "").await;
    let third = node(&store, 3, "b", "").await;
    let fourth = node(&store, 4, "c", "").await;
    // One of these can be lost
    let volume = |shelf| GroupVolume { shelf: ShelfId::new(shelf), volume: VolumeId::new(1), length: 1 };
    let group = |shelves: [u64; 3]| {
        let [data @ .., parity] = shelves.map(volume);
        GroupRecord { id: Uuid::new_v4(), created_ms: 1, data: data.to_vec(), parity: vec![parity] }
    };
    let catalog = MemoryCatalog::new(first.clone());
    for shelves in [[1, 2, 3], [1, 3, 4]] {
        catalog.group_create(&group(shelves)).await.expect("works");
    }
    let newer = format!("group:{}", Uuid::new_v4());
    first.record_put(&newer, vec![0xff; 9], None).await.expect("works").expect("it is new");
    for id in [21, 22] {
        store.add_namespace(Uuid::from_u128(id), MemoryNamespace::new(KeyOrder::Natural));
    }
    store.set_namespace_whole(Uuid::from_u128(22), false);
    report(&first, 1, ShelfStatus::Failing).await;
    report(&fourth, 4, ShelfStatus::Full).await;
    third.close().await.expect("closes");
    let stats = CompactorStats {
        checked_ms: NOW - 7 * 60 * 60 * 1000,
        chunks_short: 3,
        chunks_failed: 2,
        records_unread: 1,
        keeps_copies: true,
        clocks_apart: true,
        chunks_sharing: 6,
        groups_sharing: 7,
        groups_waiting: 8,
    };
    first.compactor_report(stats).await.expect("works");
    let found = ShelfCheck { damaged: 1, other: 2, missing: 3, mended: 2, ..ShelfCheck::default() };
    let shelves = [(ShelfId::new(3), found)].into();
    let check = RunningCheck { began_ms: NOW - 31 * 86_400_000, next: None, shelves };
    catalog.check_end(&check, NOW).await.expect("works");

    let status = look_at(&store).await;
    let states: Vec<_> = status.shelves.iter().map(|shelf| shelf.state).collect();
    assert_eq!(states, ["failing", "online", "away", "full"]);
    assert_eq!((status.shelves[2].node, status.shelves[2].free_bytes), (None, None));
    let groups =
        GroupsStatus { total: 2, degraded: 2, unreadable: 0, unsafe_without_a_zone: 1, held_back: true };
    assert_eq!(status.groups, groups);
    for expected in [
        "node 1 doesn't answer at 127.0.0.1:1 from here",
        "no node has shelf 3",
        "the disk of shelf 1 fails",
        "shelf 4 is full",
        "the loss of one zone would make 1 groups unreadable",
        "all copies 7h 0m ago: does it run?",
        "3 chunks have too few copies",
        "2 chunks could not be repaired",
        "1 records can't be read",
        "with these ids: 00000000-0000-0000-0000-000000000016. So no data of values is deleted",
        "the records of 1 groups are damaged or of a newer version, so no shelf becomes drained",
        "6 chunks have several copies on one node",
        "7 groups have several volumes on one node",
        "8 groups lack a volume or should leave a disk",
        "4 copies are bad and could not be replaced",
        "the clocks of the machines are apart",
        "the last daily check of a shelf began 31d 0h ago",
    ] {
        let is_there = status.problems.iter().any(|problem| problem.contains(expected));
        assert!(is_there, "{expected} is not in {:#?}", status.problems);
    }
    assert_eq!(status.problems.len(), 17, "{:#?}", status.problems);
    assert!(status.text(NOW).contains("Copies of chunks: 5 had too few, 7h 0m ago\n"));
    assert!(status.text(NOW).contains("Old data stays as copies"));

    // Another one that is away is too much
    fourth.close().await.expect("closes");
    let status = look_at(&store).await;
    assert_eq!((status.groups.degraded, status.groups.unreadable), (2, 1));
    assert!(status.problems.iter().any(|problem| problem.starts_with("1 groups can't be read")));
}

#[compio::test]
async fn test_an_empty_cluster_says_what_is_missing() {
    let status = look_at(&MemoryStore::new()).await;
    assert_eq!(status.copies, None);
    assert_eq!(status.problems.len(), 2, "{:?}", status.problems);
    assert!(status.text(NOW).starts_with("0 nodes, 0 of 0 disks work, 0 B of 0 B free\n"));
}

#[test]
fn test_sizes_and_times_have_the_right_units() {
    for (size, expected) in [(0, "0 B"), (1023, "1023 B"), (1536, "1.5 KiB"), (GIB, "1.0 GiB")] {
        assert_eq!(bytes(size), expected);
    }
    assert_eq!(bytes(u64::MAX), "16384.0 PiB");
    for (seconds, expected) in [(0, "0s"), (59, "59s"), (60, "1m"), (3660, "1h 1m"), (90_000, "1d 1h")] {
        assert_eq!(ago(Duration::from_secs(seconds)), expected);
    }
}

#[compio::test]
async fn test_an_archive_is_no_disk_and_a_problem_once_two_clusters_use_it() {
    let store = MemoryStore::new();
    let first = node(&store, 1, "a", "").await;
    let stats = CompactorStats { checked_ms: NOW, ..CompactorStats::default() };
    first.compactor_report(stats).await.expect("works");
    let catalog = MemoryCatalog::new(first.clone());
    let place = ArchivePlace { endpoint: "e".into(), bucket: "cold".into(), prefix: "a/".into() };
    let archive = catalog.archive_register(&place).await.expect("works");
    let status = look_at(&store).await;
    assert_eq!((status.shelves.len(), status.zones.len()), (1, 1));
    assert_eq!(status.problems, [""; 0]);

    let waiting = ArchiveRecord { frees_from_ms: NOW + 7_200_000, ..archive.clone() };
    assert!(catalog.archive_change(&archive, &waiting).await.expect("works"));
    let status = look_at(&store).await;
    assert_eq!(status.problems, [""; 0]);
    assert!(status.text(NOW).contains("nothing there is deleted for 2h"), "{}", status.text(NOW));
    assert!(!status.text(NOW + 7_200_001).contains("Archive"));

    let shared = ArchiveRecord { is_shared: true, ..waiting.clone() };
    assert!(catalog.archive_change(&waiting, &shared).await.expect("works"));
    let [problem] = &look_at(&store).await.problems[..] else { panic!("it is one") };
    assert!(problem.contains("cold/a/") && problem.contains("nothing there is deleted"), "{problem}");
    let left = ArchiveRecord { is_left: true, ..shared.clone() };
    assert!(catalog.archive_change(&shared, &left).await.expect("works"));
    let [problem] = &look_at(&store).await.problems[..] else { panic!("it is one") };
    assert!(problem.contains("only reads it"), "{problem}");
}
