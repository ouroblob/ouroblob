use std::rc::Rc;
use std::sync::Mutex;

use compio::runtime::JoinHandle;
use compio::time::sleep;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::fs::TraceEntry;
use ouroblob_meta::DiskStats;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use super::*;

const NODE: NodeId = NodeId::new(1);
/// Enough to notice that something has changed.
const SOON: Duration = Duration::from_secs(11);
/// Enough to measure every shelf again.
const MEASURED: Duration = Duration::from_secs(31);
const EIO: i32 = 5;
const ENOSPC: i32 = 28;

fn dir(number: u32) -> PathBuf {
    format!("/ouroblob/disk{number}").into()
}

/// Puts the disk with that UUID at `/ouroblob/disk<number>`, with what it had when
/// it was unplugged.
async fn plug_as(number: u32, uuid: u128) {
    plug_disk(number, uuid, "").await;
}

/// Like [`plug_as`], for a disk whose kind is said to be that.
async fn plug_disk(number: u32, uuid: u128, kind: &str) {
    let (dir, uuid) = (dir(number), Uuid::from_u128(uuid));
    unplug(number).await;
    let away = format!("/unplugged/{uuid}");
    match compio::fs::metadata(&away).await {
        Ok(_) => compio::fs::rename(away, &dir).await.expect("moves it"),
        Err(_) => compio::fs::create_dir(&dir).await.expect("creates it"),
    }
    let content = format!("{uuid} {kind}");
    compio::fs::write(dir.with_extension("uuid"), content).await.0.expect("writes it");
}

fn uuid(uuid: u128) -> String {
    Uuid::from_u128(uuid).to_string()
}

/// Creates the directory `/ouroblob/disk<number>`, unless it exists.
async fn create_directory(number: u32) {
    compio::fs::create_dir_all(dir(number)).await.expect("creates it");
}

/// Takes away the disk at `/ouroblob/disk<number>` if there is one, and its
/// directory.
async fn unplug(number: u32) {
    compio::fs::create_dir_all("/unplugged").await.expect("creates it");
    create_directory(number).await;
    let (dir, told) = (dir(number), dir(number).with_extension("uuid"));
    if let Ok(text) = compio::fs::read(&told).await {
        let text = String::from_utf8(text).expect("a UUID");
        let uuid = text.split_whitespace().next().expect("a UUID");
        compio::fs::rename(dir, format!("/unplugged/{uuid}")).await.expect("moves it");
        compio::fs::remove_file(told).await.expect("removes it");
    } else {
        compio::fs::remove_dir(dir).await.expect("is empty");
    }
}

/// Empties the disk at `/ouroblob/disk<number>`.
async fn wipe(number: u32) {
    let old = format!("/old{}", compio_sim::rand::below(u64::MAX));
    compio::fs::rename(dir(number), old).await.expect("moves what it had");
    compio::fs::create_dir(dir(number)).await.expect("creates it");
}

/// Whether nothing is on the disk at `/ouroblob/disk<number>`.
async fn is_empty(number: u32) -> bool {
    compio::fs::read_dir(dir(number)).await.expect("lists it").next().is_none()
}

async fn plug(number: u32) {
    plug_as(number, number.into()).await;
}

/// The one that has all directories of a test.
fn simulated_disk() -> compio_sim::fs::Disk {
    compio_sim::fs::Disk::current()
}

fn options() -> NodeOptions {
    NodeOptions {
        id: NODE,
        zone: "a".into(),
        data_address: "node:7000".into(),
        replica_address: "node:7001".into(),
        dir: "/ouroblob".into(),
        allow_unmounted: false,
        reserve: Reserve::Bytes(0),
    }
}

/// Starts a process. It ends with its session.
async fn start(store: &MemoryStore) -> (MemoryMeta, Ctl<MemoryMeta>) {
    start_with(store, options()).await
}

async fn start_with(store: &MemoryStore, options: NodeOptions) -> (MemoryMeta, Ctl<MemoryMeta>) {
    let meta = store.connect();
    let ctl = Ctl::start(meta.clone(), options).await.expect("starts");
    (meta, ctl)
}

/// The ids of the shelves that can be used.
fn ids(ctl: &Ctl<MemoryMeta>) -> Vec<u64> {
    ctl.shelves().iter().map(|shelf| shelf.info().id.get()).collect()
}

fn only_problem(ctl: &Ctl<MemoryMeta>) -> (PathBuf, Arc<Error>) {
    let mut problems = ctl.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    problems.remove(0)
}

#[compio_sim::test]
async fn test_new_disks_are_registered_opened_and_claimed() {
    let store = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (_, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [1, 2]);
    assert_eq!(ctl.problems().len(), 0);

    let other = store.connect();
    for number in 1..=2 {
        let record = other.shelf_find(Uuid::from_u128(number)).await.expect("reads it").expect("is there");
        assert_eq!((record.state, record.shelf.zone.as_str()), (ShelfState::Active, "a"));
        let result = other.shelf_claim(record.id, NodeId::new(2)).await;
        let Err(ouroblob_meta::Error::ShelfClaimed { node, .. }) = result else { panic!("{result:?}") };
        assert_eq!(node, NODE);
    }
}

#[compio_sim::test]
async fn test_a_disk_keeps_its_id_wherever_it_is() {
    let store = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (meta, ctl) = start(&store).await;
    let volume = ctl.shelves()[1].volume_create().await.expect("creates one").id();
    drop(ctl);
    meta.end_session();

    // Somebody swaps the disks
    unplug(2).await;
    plug_as(1, 2).await;
    plug_as(2, 1).await;
    let (_, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [2, 1]);
    ctl.shelves()[0].volume_open(volume).await.expect("came with its disk");
}

/// Registers the disk with that UUID, and does nothing else.
async fn register(store: &MemoryStore, uuid: u128) -> ShelfRecord {
    let shelf = NewShelf {
        uuid: Uuid::from_u128(uuid),
        disk: Disk::Ssd,
        zone: "a".into(),
        capacity_bytes: 1,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    };
    store.connect().shelf_register(shelf).await.expect("registers it")
}

#[compio_sim::test]
async fn test_a_registration_that_was_cut_off_is_finished() {
    let store = MemoryStore::new();
    plug(1).await;
    let record = register(&store, 1).await;
    assert_eq!(record.state, ShelfState::Registered);

    let (meta, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [record.id.get()]);
    let record = meta.shelf_find(record.shelf.uuid).await.expect("reads it").expect("is there");
    assert_eq!(record.state, ShelfState::Active);
}

#[compio_sim::test]
async fn test_a_node_is_refused_until_the_last_process_has_ended() {
    let store = MemoryStore::new();
    plug(1).await;
    let (last, ctl) = start(&store).await;
    drop(ctl);
    let error = Ctl::start(store.connect(), options()).await.expect_err("the id is taken");
    assert!(matches!(error, Error::Meta(ouroblob_meta::Error::NodeClaimed { .. })), "{error}");
    last.end_session();
    assert_eq!(ids(&start(&store).await.1), [1]);
}

#[compio_sim::test]
async fn test_a_disk_that_is_missing_doesnt_stop_the_others() {
    let store = MemoryStore::new();
    create_directory(1).await;
    plug(2).await;
    let (_, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [1]);
    let (dir, error) = only_problem(&ctl);
    assert_eq!(dir, PathBuf::from("/ouroblob/disk1"));
    assert!(matches!(*error, Error::NotMounted { .. }), "{error}");
}

/// Starts and ends a process of another node on the same machine, where only the
/// disk 1 is. Returns why it can't use it.
async fn refused(store: &MemoryStore) -> Arc<Error> {
    let options = NodeOptions { id: NodeId::new(2), ..options() };
    let meta = store.connect();
    let ctl = Ctl::start(meta.clone(), options).await.expect("starts");
    meta.end_session();
    only_problem(&ctl).1
}

#[compio_sim::test]
async fn test_a_disk_that_another_node_has_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let _first = start(&store).await;
    let error = refused(&store).await;
    let Error::Meta(ouroblob_meta::Error::ShelfClaimed { node, .. }) = *error else { panic!("{error}") };
    assert_eq!(node, NODE);
}

#[compio_sim::test]
async fn test_only_the_first_of_two_directories_on_one_disk_is_used() {
    let store = MemoryStore::new();
    plug_as(1, 7).await;
    plug_as(2, 7).await;
    let (_, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [1]);
    let (dir, error) = only_problem(&ctl);
    let Error::SameDisk { other, .. } = &*error else { panic!("{error}") };
    assert_eq!((dir, other), (PathBuf::from("/ouroblob/disk2"), &PathBuf::from("/ouroblob/disk1")));
}

#[compio_sim::test]
async fn test_an_unknown_disk_is_left_alone_if_the_cluster_says_so() {
    let store = MemoryStore::new();
    plug(1).await;
    let meta = store.connect();
    meta.config_set(AUTO_REGISTER_SHELVES, false).await.expect("sets it");
    let error = refused(&store).await;
    assert!(matches!(*error, Error::NotRegistered { uuid, .. } if uuid == Uuid::from_u128(1)), "{error}");
    assert_eq!(meta.shelf_find(Uuid::from_u128(1)).await.expect("reads it"), None);
    assert!(is_empty(1).await, "nothing is created");
}

#[compio_sim::test]
async fn test_a_disk_with_directories_of_others_gets_no_id_until_they_are_gone() {
    let store = MemoryStore::new();
    plug(1).await;
    let photos = dir(1).join("photos");
    compio::fs::create_dir(&photos).await.expect("creates it");
    let process = run(&store, &[2]).await;
    sleep(SOON).await;
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::NotAShelf { .. })), "{error}");
    assert_eq!(process.meta.shelf_find(Uuid::from_u128(1)).await.expect("looks"), None);
    // The first id went to the other one
    assert_eq!(ids(&process.ctl), [1]);

    compio::fs::remove_dir(photos).await.expect("removes it");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [2, 1]);
}

#[compio_sim::test]
async fn test_a_removed_disk_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store).await;
    meta.end_session();
    meta.shelf_set_state(Uuid::from_u128(1), ShelfState::Active, ShelfState::Removed)
        .await
        .expect("removes it");
    let error = refused(&store).await;
    assert!(matches!(*error, Error::Removed { shelf } if shelf.get() == 1), "{error}");
}

#[compio_sim::test]
async fn test_a_disk_that_lost_its_data_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store).await;
    meta.end_session();
    wipe(1).await;
    let error = refused(&store).await;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::Missing { .. })), "{error}");
}

#[compio_sim::test]
async fn test_a_disk_with_data_of_another_cluster_is_refused() {
    let first = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (_, ctl) = start(&first).await;
    for shelf in ctl.shelves() {
        shelf.volume_create().await.expect("creates one");
    }
    drop(ctl);
    unplug(2).await;
    for number in [1, 2] {
        plug_as(1, number).await;
        let store = MemoryStore::new();
        let error = refused(&store).await;
        let unknown =
            matches!(*error, Error::UnknownShelf { shelf, .. } if u128::from(shelf.get()) == number);
        assert!(unknown, "{error}");
        // Somebody registers it all the same. It gets the id 1, which only one had before
        assert_eq!(register(&store, number).await.id.get(), 1, "it was registered");
        let error = refused(&store).await;
        match &*error {
            Error::Foreign { .. } => assert_eq!(number, 1),
            Error::Shelf(ouroblob_shelf::Error::Mismatch { .. }) => assert_eq!(number, 2),
            error => panic!("{error}"),
        }
    }
}

const GIB: u64 = 1 << 30;

/// Reserves volumes on SSDs, and returns the ids of their shelves.
fn reserve(ctl: &Ctl<MemoryMeta>, reserved: &mut Vec<Reservation>, count: usize) -> Vec<u64> {
    let new = (0..count).map(|_| ctl.reserve(Disk::Ssd).expect("has room"));
    reserved.extend(new);
    reserved[reserved.len() - count..].iter().map(|new| new.shelf().info().id.get()).collect()
}

fn assert_no_shelf(ctl: &Ctl<MemoryMeta>, disk: Disk) {
    let result = ctl.reserve(disk);
    assert!(matches!(result, Err(Error::NoShelf { disk: kind }) if kind == disk), "{result:?}");
}

async fn start_with_disks(disks: &[u32]) -> Ctl<MemoryMeta> {
    for number in disks {
        plug(*number).await;
    }
    start(&MemoryStore::new()).await.1
}

#[compio_sim::test]
async fn test_more_volumes_go_where_more_is_free() {
    let ctl = start_with_disks(&[1, 2, 3]).await;
    for (shelf, gib) in ctl.shelves().iter().zip([10, 30, 20]) {
        shelf.set_free_bytes(gib * GIB);
    }
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 7), [2, 3, 2, 1, 2, 3, 2]);
    // One is given up, and another one is created and then closed
    drop(reserved.remove(1));
    let volume = reserved.remove(1).volume_create().await.expect("creates it");
    assert_eq!(reserve(&ctl, &mut reserved, 1), [3]);
    volume.close().await.expect("closes it");
    assert_eq!(reserve(&ctl, &mut reserved, 1), [2]);
}

#[compio_sim::test]
async fn test_a_volume_goes_where_the_others_leave_room_for_it() {
    let ctl = start_with_disks(&[1, 2]).await;
    let shelves = ctl.shelves();
    shelves[0].set_free_bytes(GIB - 1);
    shelves[1].set_free_bytes(GIB + GIB / 2);
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 3), [2, 2, 2]);
    assert_no_shelf(&ctl, Disk::Ssd);
    reserved.pop();
    assert_eq!(reserve(&ctl, &mut reserved, 1), [2]);
    shelves[0].set_free_bytes(GIB);
    assert_eq!(reserve(&ctl, &mut reserved, 1), [1]);
    assert_no_shelf(&ctl, Disk::Ssd);
}

#[compio_sim::test]
async fn test_a_whole_volume_goes_to_another_shelf_that_has_room_for_all_of_it() {
    let ctl = start_with_disks(&[1, 2, 3]).await;
    for (shelf, gib) in ctl.shelves().iter().zip([10, 30, 20]) {
        shelf.set_free_bytes(gib * GIB);
    }
    let place = |len, avoid: &[u64]| {
        let avoid: Vec<_> = avoid.iter().copied().map(ShelfId::new).collect();
        Some(ctl.reserve_elsewhere(Disk::Ssd, len, &avoid, true).ok()?.shelf().info().id.get())
    };
    assert_eq!(place(0, &[]), Some(2));
    assert_eq!(place(256 << 20, &[2]), Some(3));
    assert_eq!(place(0, &[2, 3]), Some(1));
    assert_eq!(place(0, &[1, 2, 3]), None);
    assert_eq!(place(15 * GIB, &[2, 3]), None);
    assert_eq!(place(15 * GIB, &[2]), Some(3));
    assert_eq!(place(u64::MAX, &[]), None);
}

#[compio_sim::test]
async fn test_a_volume_needs_the_right_kind_of_disk() {
    plug(1).await;
    plug_disk(2, 2, "hdd").await;
    let ctl = start(&MemoryStore::new()).await.1;
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 3), [1, 1, 1]);
    assert_eq!(ctl.reserve(Disk::Hdd).expect("has one").shelf().info().id.get(), 2);
}

#[compio_sim::test]
async fn test_a_disk_keeps_the_kind_it_was_registered_with() {
    let store = MemoryStore::new();
    plug(1).await;
    // The last one says nothing that makes sense
    for kind in ["", "hdd", "tape"] {
        plug_disk(1, 1, kind).await;
        let (meta, ctl) = start(&store).await;
        assert_eq!(reserve(&ctl, &mut Vec::new(), 1), [1], "{kind:?}");
        assert_no_shelf(&ctl, Disk::Hdd);
        meta.end_session();
    }
}

#[compio_sim::test]
async fn test_a_new_disk_is_refused_while_nobody_knows_its_kind() {
    let store = MemoryStore::new();
    plug_disk(1, 1, "tape").await;
    let process = run_as_it_is(&store).await;
    let (_, error) = only_problem(&process.ctl);
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::UnknownDisk { .. })), "{error}");
    sleep(SOON).await;
    assert_eq!(process.meta.shelf_find(Uuid::from_u128(1)).await.expect("reads it"), None);
    assert!(is_empty(1).await, "nothing is created");
    assert_eq!(store.node_stats(NODE), Some(NodeStats::default()));

    plug_disk(1, 1, "hdd").await;
    sleep(SOON * 2).await;
    assert_eq!(ids(&process.ctl), [1]);
    assert_eq!(store.node_stats(NODE).expect("was reported").hdd.writable, 1);
}

#[compio_sim::test]
async fn test_no_volume_goes_to_a_disk_that_fails() {
    let ctl = start_with_disks(&[1, 2]).await;
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 1), [1]);
    simulated_disk().fail_at(1, EIO, OpFilter::any());
    assert!(reserved.remove(0).volume_create().await.is_err(), "the disk fails");
    assert_eq!(reserve(&ctl, &mut reserved, 3), [2, 2, 2]);
    assert_no_shelf(&ctl, Disk::Hdd);
}

#[compio_sim::test]
async fn test_no_volume_goes_to_a_shelf_that_is_being_emptied() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store).await;
    meta.shelf_set_state(Uuid::from_u128(1), ShelfState::Active, ShelfState::Draining)
        .await
        .expect("changes it");
    meta.end_session();
    let (meta, ctl) = start(&store).await;
    assert_eq!(ids(&ctl), [1]);
    assert_no_shelf(&ctl, Disk::Ssd);
    let record = meta.shelf_find(Uuid::from_u128(1)).await.expect("reads it").expect("is there");
    assert_eq!(record.state, ShelfState::Draining);
}

/// A process that runs until it is dropped.
struct Process {
    meta: MemoryMeta,
    ctl: Rc<Ctl<MemoryMeta>>,
    task: JoinHandle<Error>,
}

async fn run(store: &MemoryStore, disks: &[u32]) -> Process {
    for number in disks {
        plug(*number).await;
    }
    run_as_it_is(store).await
}

/// Like [`run`], but some disks may be missing.
async fn run_as_it_is(store: &MemoryStore) -> Process {
    run_with(store, options()).await
}

async fn run_with(store: &MemoryStore, options: NodeOptions) -> Process {
    let (meta, ctl) = start_with(store, options).await;
    let ctl = Rc::new(ctl);
    let task = compio::runtime::spawn({
        let ctl = ctl.clone();
        async move { ctl.run().await }
    });
    Process { meta, ctl, task }
}

fn assert_claimed(store: &MemoryStore, shelves: &[u64]) {
    let node = store.node(NODE).expect("the node is claimed");
    assert_eq!((node.zone.as_str(), node.data_address.as_str()), ("a", "node:7000"));
    assert_eq!(node.replica_address, "node:7001");
    for shelf in shelves {
        assert_eq!(store.shelf_owner(ShelfId::new(*shelf)), Some(NODE));
    }
}

#[compio_sim::test]
async fn test_lost_claims_are_claimed_again() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    for _ in 0..3 {
        assert_claimed(&store, &[1, 2]);
        process.meta.end_session();
        assert_eq!(store.node(NODE), None);
        sleep(SOON).await;
    }
    assert_claimed(&store, &[1, 2]);
    assert_eq!(ids(&process.ctl), [1, 2]);
}

#[compio_sim::test]
async fn test_a_node_goes_on_while_the_store_is_away() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    store.set_away(true);
    // Its session ends in the meantime
    process.meta.end_session();
    sleep(Duration::from_secs(600)).await;
    assert_eq!(ids(&process.ctl), [1, 2]);
    process.ctl.reserve(Disk::Ssd).expect("has room").volume_create().await.expect("creates it");
    store.set_away(false);
    sleep(SOON).await;
    assert_claimed(&store, &[1, 2]);
}

#[compio_sim::test]
async fn test_a_node_stops_if_another_process_has_taken_its_id() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    process.meta.end_session();
    store.connect().node_claim(NODE, NodeRecord::default()).await.expect("is free");
    let error = process.task.await.expect("doesn't panic");
    assert!(matches!(error, Error::Meta(ouroblob_meta::Error::NodeClaimed { node: NODE })), "{error}");
}

#[compio_sim::test]
async fn test_a_shelf_that_another_node_has_taken_is_not_used_any_more() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    process.meta.end_session();
    let other = NodeId::new(2);
    store.connect().shelf_claim(ShelfId::new(1), other).await.expect("is free");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::Meta(ouroblob_meta::Error::ShelfClaimed { node, .. }) if node == other));
    assert_claimed(&store, &[2]);
    assert_eq!(store.shelf_owner(ShelfId::new(1)), Some(other));
}

/// How the shelf at that place was when it was last measured.
fn measured(process: &Process, index: usize) -> ShelfStats {
    let slots = process.ctl.slots.borrow();
    slots.values().nth(index).expect("is there").shelf.as_ref().expect("is open").stats
}

#[compio_sim::test]
async fn test_a_disk_is_used_as_soon_as_it_is_there() {
    let store = MemoryStore::new();
    create_directory(1).await;
    plug(2).await;
    let process = run_as_it_is(&store).await;
    sleep(SOON * 3).await;
    assert_eq!(ids(&process.ctl), [1]);
    plug(1).await;
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [2, 1]);
    assert_claimed(&store, &[1, 2]);
}

#[compio_sim::test]
async fn test_new_disks_get_their_ids_in_the_order_of_their_names() {
    let store = MemoryStore::new();
    let process = run(&store, &[5, 3]).await;
    assert_eq!(ids(&process.ctl), [1, 2]);
    for number in [6, 1, 4] {
        plug(number).await;
    }
    sleep(SOON).await;
    // Those of 1, 3, 4, 5 and 6
    assert_eq!(ids(&process.ctl), [3, 1, 4, 2, 5]);
    assert_claimed(&store, &[1, 2, 3, 4, 5]);
}

#[compio_sim::test]
async fn test_each_directory_is_a_shelf_and_nothing_else() {
    plug(1).await;
    for dir in ["/elsewhere", "/ouroblob/.hidden"] {
        compio::fs::create_dir(dir).await.expect("creates it");
    }
    for (path, content) in [("/file", ""), ("/ouroblob/README", ""), ("/ouroblob/link.uuid", &*uuid(7))] {
        compio::fs::write(path, content.to_owned()).await.0.expect("writes it");
    }
    compio::fs::symlink("/elsewhere", "/ouroblob/link").await.expect("links it");
    compio::fs::symlink("/file", "/ouroblob/link-to-file").await.expect("links it");
    let process = run_as_it_is(&MemoryStore::new()).await;
    for _ in 0..3 {
        assert_eq!(ids(&process.ctl), [1, 2]);
        assert_eq!(process.ctl.shelves()[1].info().uuid, Uuid::from_u128(7));
        assert_eq!(process.ctl.problems().len(), 0);
        sleep(SOON).await;
    }
}

/// The operations that write in `/ouroblob/disk1`.
fn writes() -> u64 {
    let kinds = [DiskOp::Open, DiskOp::Write, DiskOp::Mkdir, DiskOp::Unlink, DiskOp::Sync];
    // Opening the directory itself is only a look
    let is_look = |op: &TraceEntry| op.kind == DiskOp::Open && op.paths == [dir(1)];
    let trace = simulated_disk().trace(dir(1));
    trace.iter().filter(|op| kinds.contains(&op.kind) && !is_look(op)).count() as u64
}

#[compio_sim::test]
async fn test_a_directory_must_be_a_mount_point() {
    let store = MemoryStore::new();
    // First for a new disk, and then for a known one
    for known in [false, true] {
        for (kind, told) in [("ssd false", true), ("ssd what", false)] {
            plug_disk(1, 1, kind).await;
            let before = writes();
            let (meta, ctl) = start(&store).await;
            let (path, error) = only_problem(&ctl);
            assert_eq!(path, dir(1));
            assert!(error.to_string().contains("/ouroblob/disk1 is"), "{error}");
            match &*error {
                Error::NotMounted { .. } => assert!(told),
                Error::UnknownMount { .. } => assert!(!told),
                error => panic!("{error}"),
            }
            assert_eq!(writes(), before, "it was used");
            assert_eq!(meta.shelf_find(Uuid::from_u128(1)).await.expect("reads it").is_some(), known);
            meta.end_session();
        }
        let process = run_as_it_is(&store).await;
        plug(1).await;
        sleep(SOON).await;
        assert_eq!(ids(&process.ctl), [1]);
        stop(process).await.expect("stops");
    }
}

#[compio_sim::test]
async fn test_a_directory_may_be_unmounted_if_the_options_say_so() {
    for kind in ["ssd false", "ssd what"] {
        plug_disk(1, 7, kind).await;
        wipe(1).await;
        plug_disk(2, 7, kind).await;
        let (_, ctl) = start_with(&MemoryStore::new(), unmounted()).await;
        // Also if they share a file system
        assert_eq!(ids(&ctl), [1, 2]);
        assert_eq!(ctl.problems().len(), 0);
        for number in [1, 2] {
            wipe(number).await;
            unplug(number).await;
            compio::fs::rename("/unplugged", format!("/old-{kind}-{number}")).await.expect("moves it");
        }
    }
}

fn unmounted() -> NodeOptions {
    NodeOptions { allow_unmounted: true, ..options() }
}

/// Makes directories of one file system, where nothing is mounted.
async fn share(numbers: &[u32]) {
    for number in numbers {
        create_directory(*number).await;
        let told = dir(*number).with_extension("uuid");
        compio::fs::write(told, "none ssd false").await.0.expect("writes it");
    }
}

#[compio_sim::test]
async fn test_unmounted_directories_are_known_wherever_they_are() {
    let store = MemoryStore::new();
    share(&[1, 2]).await;
    let process = run_with(&store, unmounted()).await;
    assert_eq!(ids(&process.ctl), [1, 2]);
    stop(process).await.expect("stops");
    for (from, to) in [(1, 4), (2, 1), (4, 2)] {
        compio::fs::rename(dir(from), dir(to)).await.expect("moves it");
    }
    // One is a copy of another
    share(&[3]).await;
    let uuid = compio::fs::read(dir(1).join("shelf.uuid")).await.expect("has one");
    compio::fs::write(dir(3).join("shelf.uuid"), uuid).await.0.expect("writes it");
    let process = run_with(&store, unmounted()).await;
    assert_eq!(ids(&process.ctl), [2, 1]);
    let (path, error) = only_problem(&process.ctl);
    assert!(path == dir(3) && matches!(*error, Error::SameDisk { .. }), "{error}");
}

#[compio_sim::test]
async fn test_an_unmounted_shelf_is_let_go_when_another_takes_its_path() {
    let store = MemoryStore::new();
    share(&[1, 2]).await;
    let process = run_with(&store, unmounted()).await;
    wipe(1).await;
    sleep(MEASURED).await;
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::OtherDisk { shelf, .. } if shelf.get() == 1), "{error}");
    assert!(is_empty(1).await, "the other one was used");
    // It is a new one, and nobody says that it may not be used
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [3, 2]);
}

#[compio_sim::test]
async fn test_a_power_cut_gives_no_unmounted_directory_two_ids() {
    let disk = simulated_disk();
    // Each seed tries others
    for n in (1 + compio_sim::rand::below(8)..).step_by(8) {
        let store = MemoryStore::new();
        share(&[1, 2]).await;
        // Only the directory of the node is there for good, and what was moved away
        let root = compio::fs::File::open("/").await.expect("opens it");
        root.sync_all().await.expect("syncs it");
        disk.crash_at(n, CrashPoint::After, OpFilter::any().under("/ouroblob"));
        let (meta, ctl) = start_with(&store, unmounted()).await;
        let crashed = disk.is_crashed();
        drop(ctl);
        meta.end_session();
        disk.stop_failing();
        disk.restart();
        share(&[1, 2]).await;
        let (_, ctl) = start_with(&store, unmounted()).await;
        assert_eq!(ctl.problems().len(), 0, "{:?}", ctl.problems());
        let mut ids = ids(&ctl);
        ids.sort_unstable();
        assert_eq!(ids, [1, 2], "after operation {n}");
        if !crashed {
            assert!(n > 50, "only {n} operations");
            break;
        }
        drop(ctl);
        compio::fs::rename("/ouroblob", format!("/old-{n}")).await.expect("moves it");
    }
}

/// Mounts something over `/ouroblob`, or takes it away again.
async fn cover(covered: bool) {
    if covered {
        compio::fs::rename("/ouroblob", "/covered").await.expect("moves it");
        compio::fs::create_dir_all("/ouroblob/lost+found").await.expect("creates it");
    } else {
        let old = format!("/old{}", compio_sim::rand::below(u64::MAX));
        compio::fs::rename("/ouroblob", old).await.expect("moves it");
        compio::fs::rename("/covered", "/ouroblob").await.expect("moves it");
    }
}

#[compio_sim::test]
async fn test_a_shelf_is_let_go_when_another_disk_is_mounted_over_it() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    plug_as(1, 9).await;
    let before = writes();
    sleep(MEASURED).await;
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::OtherDisk { shelf, .. } if shelf.get() == 1), "{error}");
    assert!(writes() == before && is_empty(1).await, "the other disk was used");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [3, 2]);
}

#[compio_sim::test]
async fn test_nothing_is_written_to_a_file_system_without_a_uuid_that_covers_a_shelf() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    unplug(1).await;
    create_directory(1).await;
    compio::fs::write(dir(1).join("probe"), "mine").await.0.expect("writes it");
    compio::fs::write(dir(1).with_extension("uuid"), "none").await.0.expect("writes it");
    let before = writes();
    sleep(MEASURED).await;
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::OtherDisk { shelf, .. } if shelf.get() == 1), "{error}");
    sleep(MEASURED).await;
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::NoUuid { .. })), "{error}");
    assert_eq!(writes(), before, "something was written");
    let content = compio::fs::read(dir(1).join("probe")).await.expect("is still there");
    assert_eq!(content, b"mine");
}

#[compio_sim::test]
async fn test_a_shelf_is_let_go_when_its_disk_is_unmounted() {
    let store = MemoryStore::new();
    for has_uuid in [true, false] {
        let process = run(&store, &[1, 2]).await;
        plug_disk(1, 9, "ssd false").await;
        if !has_uuid {
            compio::fs::remove_file("/ouroblob/disk1.uuid").await.expect("removes it");
        }
        let before = writes();
        sleep(MEASURED + SOON).await;
        assert_eq!((ids(&process.ctl), writable(&store)), (vec![2], 1));
        let error = only_problem(&process.ctl).1;
        assert!(matches!(*error, Error::NotMounted { .. }), "{error}");
        assert_eq!(writes(), before, "something was written");
        plug(1).await;
        sleep(SOON * 2).await;
        assert_eq!((ids(&process.ctl), writable(&store)), (vec![1, 2], 2));
        stop(process).await.expect("stops");
    }
}

#[compio_sim::test]
async fn test_a_shelf_is_failing_while_nobody_can_tell_which_disk_it_is_on() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    let looks = OpFilter::any().under("/ouroblob/disk1.uuid").kinds([DiskOp::Read]);
    let before = (writes(), simulated_disk().ops(&looks));
    for nth in 1..=3 {
        simulated_disk().fail_at(nth, EIO, looks.clone());
    }
    for _ in 0..3 {
        sleep(MEASURED).await;
        assert_eq!((ids(&process.ctl), measured(&process, 0).status), (vec![1, 2], ShelfStatus::Failing));
        assert_eq!(reserve(&process.ctl, &mut Vec::new(), 1), [2]);
    }
    assert_eq!((writes(), simulated_disk().ops(&looks)), (before.0, before.1 + 3), "it was measured");
    sleep(MEASURED).await;
    assert_eq!(measured(&process, 0).status, ShelfStatus::Online);
}

#[compio_sim::test]
async fn test_a_shelf_is_not_blamed_for_a_directory_that_is_gone() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    sleep(Duration::from_secs(25)).await;
    // It is measured 5 seconds later, before the next search is done
    let search = OpFilter::any().under("/ouroblob").kinds([DiskOp::ReadDir]);
    simulated_disk().pause_at(1, SOON, search);
    cover(true).await;
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [1, 2]);
    assert_eq!(measured(&process, 0).status, ShelfStatus::Online);
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [0; 0]);
    cover(false).await;
    sleep(MEASURED + SOON).await;
    assert_eq!((ids(&process.ctl), writable(&store)), (vec![1, 2], 2));
}

/// What this thread logs, until it is dropped.
struct Logs {
    lines: Arc<Mutex<Vec<u8>>>,
    _guard: tracing::subscriber::DefaultGuard,
}

struct Writer(Arc<Mutex<Vec<u8>>>);

impl io::Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("nobody panics").write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Logs {
    /// Starts to note the warnings and errors.
    fn new() -> Self {
        let lines = Arc::<Mutex<Vec<u8>>>::default();
        let writer = lines.clone();
        let logs = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .without_time()
            .with_writer(move || Writer(writer.clone()));
        Self { lines, _guard: tracing::subscriber::set_default(logs.finish()) }
    }

    /// Returns the lines since the last time.
    fn take(&self) -> Vec<String> {
        let lines = std::mem::take(&mut *self.lines.lock().expect("nobody panics"));
        String::from_utf8(lines).expect("text").lines().map(str::to_owned).collect()
    }
}

fn assert_only_line(logs: &Logs, level: &str, text: &str) {
    let lines = logs.take();
    let [line] = &lines[..] else { panic!("{lines:?}") };
    assert!(line.contains(level) && line.contains(text), "{line}");
}

#[compio_sim::test]
async fn test_one_error_tells_that_something_is_mounted_over_all_shelves() {
    let process = run(&MemoryStore::new(), &[1, 2, 3]).await;
    let logs = Logs::new();
    for seconds in [3, 25] {
        sleep(Duration::from_secs(seconds)).await;
        cover(true).await;
        sleep(Duration::from_secs(100)).await;
        // It also looks at the files with the UUIDs, which are no shelves, and may have just found one
        let mut lines = logs.take();
        lines.retain(|line| !line.contains("can't use the shelf") || !line.contains(".uuid: No such file"));
        let [line] = &lines[..] else { panic!("{lines:?}") };
        assert!(
            line.contains("ERROR") && line.contains("all shelves are gone. Is something mounted"),
            "{line}"
        );
        cover(false).await;
        sleep(SOON * 2).await;
        assert_eq!((ids(&process.ctl), logs.take().len()), (vec![1, 2, 3], 0));
    }
    // Just one of them is told by its name
    unplug(1).await;
    sleep(Duration::from_secs(100)).await;
    assert_only_line(&logs, "ERROR", "/ouroblob/disk1 is gone");
}

#[compio_sim::test]
async fn test_a_node_waits_for_its_first_disk() {
    let logs = Logs::new();
    let process = run_as_it_is(&MemoryStore::new()).await;
    sleep(Duration::from_secs(100)).await;
    assert_only_line(&logs, "WARN", "No such file or directory");
    compio::fs::create_dir("/ouroblob").await.expect("creates it");
    sleep(Duration::from_secs(100)).await;
    assert_only_line(&logs, "WARN", "no disk is mounted in it");
    let list = OpFilter::any().under("/ouroblob").kinds([DiskOp::ReadDir]);
    for nth in 1..=5 {
        simulated_disk().fail_at(nth, EIO, list.clone());
    }
    sleep(SOON * 4).await;
    assert_only_line(&logs, "WARN", "can't find any disks");
    sleep(SOON * 2).await;
    logs.take();
    plug(1).await;
    sleep(SOON).await;
    assert_eq!((ids(&process.ctl), logs.take().len()), (vec![1], 0));
}

#[compio_sim::test]
async fn test_whoever_uses_the_shelves_hears_when_they_change() {
    let process = run(&MemoryStore::new(), &[1]).await;
    let changed = async || compio::time::timeout(SOON * 3, process.ctl.shelves_changed()).await.is_ok();
    // The first ones are a change, too
    assert_eq!([changed().await, changed().await], [true, false]);
    plug(2).await;
    assert_eq!([changed().await, changed().await], [true, false]);
    assert_eq!(ids(&process.ctl), [1, 2]);
    unplug(1).await;
    assert_eq!([changed().await, changed().await], [true, false]);
    assert_eq!(ids(&process.ctl), [2]);
}

#[compio_sim::test]
async fn test_a_disk_that_moves_with_its_directory_is_used_there() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    unplug(1).await;
    sleep(SOON).await;
    assert_eq!((ids(&process.ctl), process.ctl.problems().len()), (vec![2], 0));
    plug_as(3, 1).await;
    sleep(SOON * 2).await;
    assert_eq!((ids(&process.ctl), process.ctl.problems().len()), (vec![2, 1], 0));
    assert_eq!(process.ctl.shelves()[1].volume_create().await.expect("creates it").id().get(), 1);
    assert_eq!(store.node_stats(NODE).expect("was reported").ssd.shelves, 2);
}

#[compio_sim::test]
async fn test_a_disk_that_moves_is_used_there_while_its_last_place_hangs() {
    let process = run(&MemoryStore::new(), &[1, 2]).await;
    simulated_disk().pause_at(1, Duration::from_secs(600), OpFilter::any().under(dir(1)));
    sleep(MEASURED).await;
    unplug(1).await;
    sleep(SOON).await;
    // Another one comes there, but nobody looks at it yet
    plug(4).await;
    compio::fs::rename(dir(4), dir(1)).await.expect("moves it");
    compio::fs::rename("/ouroblob/disk4.uuid", "/ouroblob/disk1.uuid").await.expect("moves it");
    plug_as(3, 1).await;
    sleep(SOON * 2).await;
    assert_eq!(ids(&process.ctl), [2, 1]);
}

#[compio_sim::test]
async fn test_a_disk_that_fails_at_its_last_place_gets_no_volumes_at_the_new_one() {
    let process = run(&MemoryStore::new(), &[1, 2]).await;
    let probe = OpFilter::any().under("/ouroblob/disk1/probe");
    simulated_disk().pause_at(1, Duration::from_secs(60), probe);
    sleep(MEASURED).await;
    unplug(1).await;
    sleep(SOON).await;
    plug_as(3, 1).await;
    sleep(SOON * 2).await;
    assert_eq!(ids(&process.ctl), [2, 1]);
    // The measurement at the last place fails now, long before the next one
    sleep(MEASURED).await;
    assert_eq!(reserve(&process.ctl, &mut Vec::new(), 3), [2, 2, 2]);
}

#[compio_sim::test]
async fn test_a_directory_that_is_gone_is_no_problem() {
    let store = MemoryStore::new();
    create_directory(1).await;
    let process = run(&store, &[2]).await;
    assert_eq!(only_problem(&process.ctl).0, dir(1));
    compio::fs::remove_dir(dir(1)).await.expect("is empty");
    // Also not while its shelf is still tried
    sleep(Duration::from_millis(10_001)).await;
    for _ in 0..2 {
        assert_eq!(process.ctl.problems().len(), 0);
        sleep(SOON).await;
    }
    assert_eq!(process.ctl.slots.borrow().len(), 1);
}

#[compio_sim::test]
async fn test_all_shelves_come_back_with_their_directories() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    for _ in 0..3 {
        cover(true).await;
        sleep(SOON).await;
        assert_eq!((ids(&process.ctl), process.ctl.problems().len()), (vec![], 0));
        sleep(MEASURED).await;
        assert_eq!(store.node_stats(NODE), Some(NodeStats::default()));
        cover(false).await;
        sleep(SOON * 2).await;
        assert_eq!((ids(&process.ctl), writable(&store)), (vec![1, 2], 2));
    }
}

#[compio_sim::test]
async fn test_a_new_disk_that_hangs_holds_up_no_other_new_one() {
    let process = run(&MemoryStore::new(), &[1]).await;
    // Also when it is tried again
    for attempt in [1, 2] {
        let look = OpFilter::any().under(dir(2)).kinds([DiskOp::Stat]);
        simulated_disk().pause_at(attempt, Duration::from_secs(600), look);
    }
    let content = uuid(2);
    compio::fs::create_dir(dir(2)).await.expect("creates it");
    compio::fs::write("/ouroblob/disk2.uuid", content).await.0.expect("writes it");
    plug(3).await;
    sleep(SOON + PATIENCE).await;
    assert_eq!(ids(&process.ctl), [1, 2]);
    // It still looks for others
    plug(4).await;
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [1, 2, 3]);
    assert_eq!(only_problem(&process.ctl).0, dir(2));
}

#[compio_sim::test]
async fn test_an_unknown_disk_is_used_as_soon_as_the_cluster_allows_it() {
    let store = MemoryStore::new();
    store.connect().config_set(AUTO_REGISTER_SHELVES, false).await.expect("sets it");
    let process = run(&store, &[1]).await;
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [0; 0]);
    store.connect().config_set(AUTO_REGISTER_SHELVES, true).await.expect("sets it");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [1]);
}

#[compio_sim::test]
async fn test_a_shelf_is_measured_again_and_again() {
    let process = run(&MemoryStore::new(), &[1]).await;
    let shelf = process.ctl.shelves().remove(0);
    let steps =
        [(5 * GIB, ShelfStatus::Online), (GIB / 2, ShelfStatus::Full), (2 * GIB, ShelfStatus::Online)];
    for (volumes, (free_bytes, status)) in steps.into_iter().enumerate() {
        shelf.set_free_bytes(free_bytes);
        sleep(MEASURED).await;
        let stats = ShelfStats { status, total_bytes: 1 << 40, free_bytes, volumes: volumes as u64 };
        assert_eq!(measured(&process, 0), stats);
        shelf.volume_create().await.expect("creates one");
    }
}

#[compio_sim::test]
async fn test_a_shelf_that_cant_create_files_gets_no_volumes_until_it_can() {
    let process = run(&MemoryStore::new(), &[1, 2]).await;
    let shelf = process.ctl.shelves().remove(0);
    let next_fails = |file, errno| {
        let file = OpFilter::any().under(dir(1).join(file)).kinds([DiskOp::Open]);
        simulated_disk().fail_at(1, errno, file);
    };
    next_fails("volumes", ENOSPC);
    assert!(shelf.volume_create().await.is_err(), "it is full");
    let mut reserved = Vec::new();
    assert_eq!(reserve(&process.ctl, &mut reserved, 3), [2, 2, 2]);
    // The measurement finds no room either
    next_fails("probe", ENOSPC);
    sleep(MEASURED).await;
    assert_eq!(measured(&process, 0), ShelfStats { status: ShelfStatus::Full, ..measured(&process, 1) });
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [2]);
    sleep(MEASURED).await;
    assert_eq!(measured(&process, 0).status, ShelfStatus::Online);
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [1]);

    // Failing is worse than full
    next_fails("volumes", EIO);
    assert!(shelf.volume_create().await.is_err(), "the disk fails");
    next_fails("probe", ENOSPC);
    sleep(MEASURED).await;
    assert!(shelf.load().full);
    assert_eq!(measured(&process, 0).status, ShelfStatus::Failing);
}

#[compio_sim::test]
async fn test_a_slow_disk_holds_up_neither_the_others_nor_the_claims() {
    let store = MemoryStore::new();
    plug(1).await;
    create_directory(2).await;
    plug(3).await;
    // The second one is slow while it is tried again, the first one while it is measured
    let process = run_as_it_is(&store).await;
    for dir in ["/ouroblob/disk1", "/ouroblob/disk2.uuid"] {
        simulated_disk().pause_at(1, Duration::from_secs(600), OpFilter::any().under(dir));
    }
    sleep(MEASURED).await;
    process.ctl.shelves()[1].set_free_bytes(0);
    process.meta.end_session();
    sleep(MEASURED).await;
    assert_claimed(&store, &[1, 2]);
    assert_eq!(measured(&process, 2).status, ShelfStatus::Full);
}

fn assert_reported(store: &MemoryStore, shelf: u64, status: ShelfStatus, free_bytes: u64) {
    let stats = store.shelf_stats(ShelfId::new(shelf)).expect("was reported");
    assert_eq!((stats.status, stats.free_bytes), (status, free_bytes));
}

#[compio_sim::test]
async fn test_a_node_tells_how_much_room_it_has() {
    let store = MemoryStore::new();
    plug(1).await;
    create_directory(2).await;
    // The second one is missing, and nobody knows its kind
    let process = run_as_it_is(&store).await;
    sleep(Duration::from_millis(1)).await;
    let empty = 1 << 40;
    assert_reported(&store, 1, ShelfStatus::Online, empty);
    let ssd = DiskStats { shelves: 1, writable: 1, total_bytes: empty, free_bytes: empty };
    let node = || store.node_stats(NODE).expect("was reported");
    assert_eq!(node(), NodeStats { ssd, ..NodeStats::default() });

    plug(2).await;
    sleep(SOON * 2).await;
    assert_reported(&store, 2, ShelfStatus::Online, empty);
    assert_eq!(
        node().ssd,
        DiskStats { shelves: 2, writable: 2, total_bytes: 2 * empty, free_bytes: 2 * empty }
    );

    simulated_disk().fail_at(1, EIO, OpFilter::any().under("/ouroblob/disk1"));
    assert!(process.ctl.shelves()[0].volume_create().await.is_err(), "the disk fails");
    sleep(MEASURED + SOON).await;
    assert_reported(&store, 1, ShelfStatus::Failing, empty);
    assert_eq!(node().ssd, DiskStats { shelves: 2, ..ssd });
}

#[compio_sim::test]
async fn test_only_what_changed_enough_is_reported() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    let shelf = process.ctl.shelves().remove(0);
    let (empty, percent) = (1 << 40, (1 << 40) / 100);
    for (free_bytes, reported) in [
        (empty - percent + 1, empty),
        (empty - percent, empty - percent),
        (empty - 1, empty - percent),
        (empty, empty),
    ] {
        shelf.set_free_bytes(free_bytes);
        sleep(MEASURED + SOON).await;
        assert_reported(&store, 1, ShelfStatus::Online, reported);
        assert_eq!(store.node_stats(NODE).expect("was reported").ssd.free_bytes, reported);
    }
}

#[compio_sim::test]
async fn test_everything_is_reported_again_after_a_claim_was_lost() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    sleep(MEASURED).await;
    let before = (store.node_stats(NODE), store.shelf_stats(ShelfId::new(1)));
    assert!(before.0.is_some() && before.1.is_some());
    for away in [Duration::ZERO, Duration::from_secs(100)] {
        store.set_away(true);
        process.meta.end_session();
        sleep(away).await;
        store.set_away(false);
        sleep(SOON + MEASURED).await;
        assert_eq!((store.node_stats(NODE), store.shelf_stats(ShelfId::new(1))), before);
    }
}

#[compio_sim::test]
async fn test_a_disk_that_hangs_gets_no_volumes_until_it_answers() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    simulated_disk().pause_at(1, Duration::from_secs(100), OpFilter::any().under("/ouroblob/disk1"));
    sleep(MEASURED + PATIENCE).await;
    assert_reported(&store, 1, ShelfStatus::Failing, 1 << 40);
    let mut reserved = Vec::new();
    assert_eq!(reserve(&process.ctl, &mut reserved, 3), [2, 2, 2]);
    // Its claim is new, but it still hangs
    process.meta.end_session();
    sleep(SOON * 2).await;
    assert_reported(&store, 1, ShelfStatus::Failing, 1 << 40);
    sleep(Duration::from_secs(100)).await;
    assert_reported(&store, 1, ShelfStatus::Online, 1 << 40);
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [1]);
}

/// Changes the state of the shelf on `/ouroblob/disk1`, and waits until its node must know.
async fn change_state(process: &Process, from: ShelfState, to: ShelfState) {
    process.meta.shelf_set_state(Uuid::from_u128(1), from, to).await.expect("changes it");
    sleep(MEASURED + SOON).await;
}

fn writable(store: &MemoryStore) -> u64 {
    store.node_stats(NODE).expect("was reported").ssd.writable.into()
}

#[compio_sim::test]
async fn test_a_running_node_notices_that_the_state_of_a_shelf_has_changed() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    let mut reserved = Vec::new();
    change_state(&process, ShelfState::Active, ShelfState::Draining).await;
    assert_eq!(reserve(&process.ctl, &mut reserved, 3), [2, 2, 2]);
    assert_eq!((ids(&process.ctl), writable(&store)), (vec![1, 2], 1));

    // The last state counts
    store.set_away(true);
    sleep(MEASURED).await;
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [2]);
    store.set_away(false);

    change_state(&process, ShelfState::Draining, ShelfState::Active).await;
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [1]);
    assert_eq!(writable(&store), 2);
    store.set_away(true);
    sleep(MEASURED).await;
    assert_eq!(reserve(&process.ctl, &mut reserved, 1), [1]);
}

#[compio_sim::test]
async fn test_a_running_node_lets_go_of_a_shelf_that_was_removed() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    for hangs in [false, true] {
        if hangs {
            simulated_disk().pause_at(1, Duration::from_secs(600), OpFilter::any().under("/ouroblob/disk1"));
            sleep(MEASURED).await;
        }
        change_state(&process, ShelfState::Active, ShelfState::Removed).await;
        assert_eq!((ids(&process.ctl), writable(&store)), (vec![2], 1));
        let (dir, error) = only_problem(&process.ctl);
        assert_eq!(dir, PathBuf::from("/ouroblob/disk1"));
        assert!(matches!(*error, Error::Removed { shelf } if shelf.get() == 1), "{error}");
        if !hangs {
            change_state(&process, ShelfState::Removed, ShelfState::Active).await;
            assert_eq!((ids(&process.ctl), writable(&store)), (vec![1, 2], 2));
        }
    }
}

/// Lets another node take the shelf 1 from the process.
async fn take(store: &MemoryStore, process: &Process) -> MemoryMeta {
    process.meta.end_session();
    let other = store.connect();
    other.shelf_claim(ShelfId::new(1), NodeId::new(2)).await.expect("is free");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [2]);
    other
}

/// Checks that the shelf 1 is in use, but gets no volumes.
async fn assert_failing(store: &MemoryStore, process: &Process) {
    assert_eq!(ids(&process.ctl), [1, 2]);
    assert_eq!(reserve(&process.ctl, &mut Vec::new(), 3), [2, 2, 2]);
    // Another measurement doesn't change that
    for _ in 0..2 {
        assert_eq!(measured(process, 0).status, ShelfStatus::Failing);
        assert_reported(store, 1, ShelfStatus::Failing, 1 << 40);
        sleep(MEASURED).await;
    }
}

#[compio_sim::test]
async fn test_a_disk_that_failed_gets_no_volumes_when_its_shelf_comes_back() {
    for only_measured in [false, true] {
        let store = MemoryStore::new();
        let process = run(&store, &[1, 2]).await;
        if only_measured {
            simulated_disk().fail_at(1, EIO, OpFilter::any().under("/ouroblob/disk1/probe"));
            sleep(MEASURED).await;
        } else {
            simulated_disk().fail_at(1, EIO, OpFilter::any().under("/ouroblob/disk1"));
            assert!(process.ctl.shelves()[0].volume_create().await.is_err(), "the disk fails");
        }
        let other = take(&store, &process).await;
        other.end_session();
        sleep(MEASURED).await;
        assert_failing(&store, &process).await;

        // Another disk in its place is fine
        let _other = take(&store, &process).await;
        plug_as(1, 9).await;
        sleep(MEASURED).await;
        assert_eq!(ids(&process.ctl), [3, 2]);
        assert_eq!(reserve(&process.ctl, &mut Vec::new(), 1), [3]);
        process.task.cancel().await;
        wipe(1).await;
        plug(1).await;
        for number in [1, 2] {
            wipe(number).await;
        }
    }
}

#[compio_sim::test]
async fn test_a_disk_that_fails_after_its_shelf_was_taken_gets_no_volumes_later() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    let volume = process.ctl.shelves()[0].volume_create().await.expect("creates it");
    let other = take(&store, &process).await;
    other.end_session();
    sleep(MEASURED).await;
    // Not while somebody writes to it
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::Locked { .. })), "{error}");
    simulated_disk().fail_at(1, EIO, OpFilter::any().under("/ouroblob/disk1"));
    assert!(volume.close().await.is_err(), "the disk fails");
    sleep(SOON).await;
    assert_failing(&store, &process).await;
}

#[compio_sim::test]
async fn test_a_disk_that_fails_while_its_shelf_is_opened_gets_no_volumes() {
    let store = MemoryStore::new();
    simulated_disk().fail_at(1, EIO, OpFilter::any().under("/ouroblob/disk1/probe"));
    let process = run(&store, &[1, 2]).await;
    assert_eq!(ids(&process.ctl).len(), 1);
    sleep(SOON).await;
    assert_failing(&store, &process).await;
}

#[compio_sim::test]
async fn test_a_disk_that_hangs_at_the_start_doesnt_hold_up_the_others() {
    let store = MemoryStore::new();
    let hang = Duration::from_secs(300);
    simulated_disk().pause_at(1, hang, OpFilter::any().under("/ouroblob/disk1.uuid").kinds([DiskOp::Read]));
    let before = compio::time::Instant::now();
    let process = run(&store, &[1, 2]).await;
    assert!(before.elapsed() < PATIENCE * 2);
    assert_eq!(process.ctl.shelves()[0].info().uuid, Uuid::from_u128(2));
    let (dir, error) = only_problem(&process.ctl);
    assert_eq!(dir, PathBuf::from("/ouroblob/disk1"));
    assert!(matches!(*error, Error::NotOpen { .. }), "{error}");
    sleep(SOON).await;
    assert_eq!(process.ctl.shelves().len(), 2);
}

/// Stops a process as the program does.
async fn stop(process: Process) -> Result<(), Error> {
    process.task.cancel().await;
    let result = process.ctl.stop().await;
    assert_eq!(ids(&process.ctl), [0; 0]);
    result
}

#[compio_sim::test]
async fn test_the_next_process_can_start_right_after_a_clean_stop() {
    let store = MemoryStore::new();
    for _ in 0..3 {
        let process = run(&store, &[1, 2]).await;
        assert_claimed(&store, &[1, 2]);
        assert_eq!(ids(&process.ctl), [1, 2]);
        sleep(Duration::from_millis(compio_sim::rand::below(40_000))).await;
        stop(process).await.expect("stops");
        assert_eq!((store.node(NODE), store.shelf_owner(ShelfId::new(1))), (None, None));
    }
}

#[compio_sim::test]
async fn test_a_stop_while_the_store_is_away_leaves_the_claims() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    store.set_away(true);
    let error = stop(process).await.expect_err("the store is away");
    assert!(matches!(error, Error::Meta(ouroblob_meta::Error::Unreachable(_))), "{error}");
    assert_claimed(&store, &[1]);
}

/// Checks that nobody has the shelf 1, and that no stats of it are left.
fn assert_free(store: &MemoryStore) {
    let shelf = ShelfId::new(1);
    assert_eq!((store.shelf_owner(shelf), store.shelf_stats(shelf)), (None, None));
}

#[compio_sim::test]
async fn test_a_shelf_that_is_let_go_is_free_for_other_nodes() {
    for way in 0..4 {
        let store = MemoryStore::new();
        let process = run(&store, &[1, 2]).await;
        sleep(SOON).await;
        assert!(store.shelf_stats(ShelfId::new(1)).is_some());
        match way {
            0 => unplug(1).await,
            1 => plug_disk(1, 9, "ssd false").await,
            2 => plug_as(1, 9).await,
            _ => change_state(&process, ShelfState::Active, ShelfState::Removed).await,
        }
        sleep(MEASURED + SOON).await;
        assert_free(&store);
        assert_claimed(&store, &[2]);
        stop(process).await.expect("stops");
        for number in [1, 2] {
            plug(number).await;
            wipe(number).await;
        }
    }
}

#[compio_sim::test]
async fn test_a_shelf_is_free_only_once_nobody_writes_to_it() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    let volume = process.ctl.shelves()[0].volume_create().await.expect("creates it");
    // Its file moves along, and it is the only disk
    unplug(1).await;
    sleep(MEASURED * 3).await;
    assert_eq!(ids(&process.ctl), [0; 0]);
    assert_claimed(&store, &[1]);
    drop(volume);
    sleep(SOON).await;
    assert_free(&store);
}

#[compio_sim::test]
async fn test_a_shelf_that_is_let_go_while_the_store_is_away_is_free_once_it_is_back() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    store.set_away(true);
    unplug(1).await;
    sleep(MEASURED * 3).await;
    assert_claimed(&store, &[1, 2]);
    store.set_away(false);
    sleep(SOON).await;
    assert_free(&store);
    assert_claimed(&store, &[2]);
    // Another node may have it now, and keeps it
    let other = NodeId::new(2);
    store.connect().shelf_claim(ShelfId::new(1), other).await.expect("is free");
    sleep(MEASURED).await;
    assert_eq!(store.shelf_owner(ShelfId::new(1)), Some(other));
    assert_eq!(ids(&process.ctl), [2]);
}

#[compio_sim::test]
async fn test_a_shelf_that_moves_to_another_directory_stays_claimed() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    unplug(1).await;
    plug_as(3, 1).await;
    for _ in 0..60 {
        assert_claimed(&store, &[1, 2]);
        sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(ids(&process.ctl), [2, 1]);
}

#[compio_sim::test]
async fn test_no_two_shelves_have_the_same_id_when_the_store_has_lost_its_data() {
    for written in [false, true] {
        let store = MemoryStore::new();
        let process = run(&store, &[1]).await;
        let volume = process.ctl.shelves()[0].volume_create().await.expect("creates it");
        let volume = written.then_some(volume);
        store.lose_data();
        plug(2).await;
        sleep(SOON).await;
        // The node has claimed it again by now, from a store that doesn't know it
        assert!(process.ctl.shelves().iter().all(|shelf| shelf.info().uuid != Uuid::from_u128(1)));
        if written {
            // As long as somebody writes to the first one, no other takes its place
            sleep(MEASURED).await;
            assert_eq!(ids(&process.ctl), [0; 0]);
            let problems = process.ctl.problems();
            assert!(matches!(*problems[1].1, Error::SameShelf { .. }), "{problems:?}");
            assert!(is_empty(2).await, "it was used");
            drop(volume);
        }
        sleep(MEASURED).await;
        let shelves = process.ctl.shelves();
        assert_eq!((shelves.len(), shelves[0].info().uuid), (1, Uuid::from_u128(2)));
        let (place, error) = only_problem(&process.ctl);
        assert!(place == dir(1) && matches!(*error, Error::UnknownShelf { .. }), "{error}");
        assert_eq!(process.meta.shelf_find(Uuid::from_u128(1)).await.expect("looks"), None);
        assert_claimed(&store, &[1]);
        stop(process).await.expect("stops");
        for number in [1, 2] {
            wipe(number).await;
        }
        unplug(2).await;
    }
}

#[compio_sim::test]
async fn test_a_shelf_with_another_record_than_before_is_let_go() {
    for others in [0, 1] {
        let store = MemoryStore::new();
        let process = run(&store, &[1]).await;
        let shelf = process.ctl.shelves().remove(0);
        shelf.volume_create().await.expect("creates it").close().await.expect("closes it");
        drop(shelf);
        store.lose_data();
        // As new, with the same id or another one
        for uuid in [7, 1].into_iter().skip(1 - others) {
            assert_eq!(register(&store, uuid).await.state, ShelfState::Registered);
        }
        sleep(SOON).await;
        assert_eq!(ids(&process.ctl), [0; 0]);
        // Also when it is tried again, as it has data
        sleep(MEASURED).await;
        assert_eq!(ids(&process.ctl), [0; 0]);
        stop(process).await.expect("stops");
        wipe(1).await;
    }
}

#[compio_sim::test]
async fn test_a_node_shows_how_its_shelves_are() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    let is_shown = |line: &str| {
        let mut page = Page::default();
        process.ctl.metrics(&mut page);
        let text = page.into_text();
        assert!(text.lines().any(|found| found == line), "{line} is not in\n{text}");
    };
    let first = "shelf=\"1\",dir=\"/ouroblob/disk1\",disk=\"SSD\"";
    is_shown(&format!("ouroblob_shelf_size_bytes{{{first}}} 1099511627776"));
    is_shown(&format!("ouroblob_shelf_state{{{first},state=\"online\"}} 1"));
    is_shown(&format!("ouroblob_shelf_state{{{first},state=\"failing\"}} 0"));
    is_shown("ouroblob_disks_unusable 0");
    process.ctl.ready().expect("it has shelves");

    let shelf = process.ctl.shelves().remove(0);
    shelf.set_free_bytes(7);
    is_shown(&format!("ouroblob_shelf_free_bytes{{{first}}} 7"));
    sleep(MEASURED).await;
    is_shown(&format!("ouroblob_shelf_state{{{first},state=\"full\"}} 1"));

    // Another node can have its shelves some time after the last claim
    store.set_away(true);
    sleep(Duration::from_secs(1000)).await;
    let mut page = Page::default();
    process.ctl.metrics(&mut page);
    let text = page.into_text();
    let age = text.lines().find_map(|line| line.strip_prefix("ouroblob_claims_age_seconds "));
    let age: f64 = age.expect("it is there").parse().expect("a number");
    assert!((1000.0..1010.0).contains(&age), "{age}");
    process.ctl.ready().expect("it still has its data");

    drop(shelf);
    store.set_away(false);
    unplug(1).await;
    unplug(2).await;
    sleep(SOON).await;
    process.ctl.ready().expect_err("it has no disk");
}

/// What users leave free is for whoever frees space.
#[compio_sim::test]
async fn test_users_leave_room_on_a_full_disk_for_what_frees_space() {
    plug(1).await;
    let store = MemoryStore::new();
    let options = NodeOptions { reserve: Reserve::Bytes(20 * GIB), ..options() };
    let ctl = Rc::new(Ctl::start(store.connect(), options).await.expect("starts"));
    let running = ctl.clone();
    let run = compio::runtime::spawn(async move { running.run().await });
    let shelf = ctl.shelves().remove(0);
    shelf.set_free_bytes(20 * GIB - 1);
    sleep(MEASURED + SOON).await;
    assert_no_shelf(&ctl, Disk::Ssd);
    ctl.reserve_elsewhere(Disk::Ssd, 0, &[], true).expect("there is room for that");
    assert!(ctl.reserve_elsewhere(Disk::Ssd, 0, &[], false).is_err(), "it frees nothing");
    let stats = store.node_stats(NODE).expect("was reported").ssd;
    assert_eq!((stats.writable, stats.free_bytes), (0, 20 * GIB - 1));

    shelf.set_free_bytes(GIB - 1);
    assert!(ctl.reserve_elsewhere(Disk::Ssd, 0, &[], true).is_err(), "the disk needs the rest");
    shelf.set_free_bytes(21 * GIB);
    sleep(MEASURED + SOON).await;
    assert_eq!(writable(&store), 1);
    ctl.reserve(Disk::Ssd).expect("there is room again");
    drop(run);
}
