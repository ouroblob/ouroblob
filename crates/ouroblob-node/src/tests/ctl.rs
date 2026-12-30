use std::rc::Rc;

use compio::runtime::JoinHandle;
use compio::time::sleep;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use super::*;

const NODE: NodeId = NodeId::new(1);
/// Enough to notice that something has changed.
const SOON: Duration = Duration::from_secs(11);

/// Puts the disk with that UUID at `/disk<number>`.
async fn plug_as(number: u32, uuid: u128) {
    let content = Uuid::from_u128(uuid).to_string();
    compio::fs::write(format!("/disk{number}.uuid"), content).await.0.expect("writes it");
}

async fn plug(number: u32) {
    plug_as(number, number.into()).await;
}

fn shelf(number: u32) -> ShelfOptions {
    ShelfOptions { dir: format!("/disk{number}").into(), disk: Disk::Ssd }
}

fn options(disks: &[u32]) -> NodeOptions {
    NodeOptions { id: NODE, zone: "a".into(), shelves: disks.iter().copied().map(shelf).collect() }
}

/// Starts a process that has these disks. It ends with its session.
async fn start(store: &MemoryStore, disks: &[u32]) -> (MemoryMeta, Ctl<MemoryMeta>) {
    let meta = store.connect();
    let ctl = Ctl::start(meta.clone(), options(disks)).await.expect("starts");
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
    let (_, ctl) = start(&store, &[1, 2]).await;
    assert_eq!(ids(&ctl), [1, 2]);
    assert_eq!(ctl.problems().len(), 0);

    let other = store.connect();
    for number in 1..=2 {
        let record = other.find_shelf(Uuid::from_u128(number)).await.expect("reads it").expect("is there");
        assert_eq!((record.state, record.shelf.zone.as_str()), (ShelfState::Active, "a"));
        let result = other.claim_shelf(record.id, NodeId::new(2)).await;
        let Err(ouroblob_meta::Error::ShelfClaimed { node, .. }) = result else { panic!("{result:?}") };
        assert_eq!(node, NODE);
    }
}

#[compio_sim::test]
async fn test_a_disk_keeps_its_id_wherever_it_is() {
    let store = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (meta, ctl) = start(&store, &[1, 2]).await;
    let volume = ctl.shelves()[1].new_volume().await.expect("creates one").id();
    drop(ctl);
    meta.end_session();

    // Somebody swaps the disks
    for (from, to) in [("/disk1", "/disk3"), ("/disk2", "/disk1"), ("/disk3", "/disk2")] {
        compio::fs::rename(from, to).await.expect("moves it");
    }
    plug_as(1, 2).await;
    plug_as(2, 1).await;
    let (_, ctl) = start(&store, &[1, 2]).await;
    assert_eq!(ids(&ctl), [2, 1]);
    ctl.shelves()[0].open_volume(volume).await.expect("came with its disk");
}

#[compio_sim::test]
async fn test_a_registration_that_was_cut_off_is_finished() {
    let store = MemoryStore::new();
    plug(1).await;
    let found = probe("/disk1".as_ref(), Disk::Ssd, "a").await.expect("has a UUID");
    let record = store.connect().register_shelf(found).await.expect("registers it");
    assert_eq!(record.state, ShelfState::Registered);

    let (meta, ctl) = start(&store, &[1]).await;
    assert_eq!(ids(&ctl), [record.id.get()]);
    let record = meta.find_shelf(record.shelf.uuid).await.expect("reads it").expect("is there");
    assert_eq!(record.state, ShelfState::Active);
}

#[compio_sim::test]
async fn test_a_node_is_refused_until_the_last_process_has_ended() {
    let store = MemoryStore::new();
    plug(1).await;
    let (last, ctl) = start(&store, &[1]).await;
    drop(ctl);
    let error = Ctl::start(store.connect(), options(&[1])).await.expect_err("the id is taken");
    assert!(matches!(error, Error::Meta(ouroblob_meta::Error::NodeClaimed { .. })), "{error}");
    last.end_session();
    assert_eq!(ids(&start(&store, &[1]).await.1), [1]);
}

#[compio_sim::test]
async fn test_a_disk_that_is_missing_doesnt_stop_the_others() {
    let store = MemoryStore::new();
    plug(2).await;
    let (_, ctl) = start(&store, &[1, 2]).await;
    assert_eq!(ids(&ctl), [1]);
    let (dir, error) = only_problem(&ctl);
    assert_eq!(dir, PathBuf::from("/disk1"));
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::Io { .. })), "{error}");
}

/// Starts and ends a process of another node that has just this disk. Returns why it can't use it.
async fn refused(store: &MemoryStore, shelf: ShelfOptions) -> Arc<Error> {
    let options = NodeOptions { id: NodeId::new(2), zone: "a".into(), shelves: vec![shelf] };
    let meta = store.connect();
    let ctl = Ctl::start(meta.clone(), options).await.expect("starts");
    meta.end_session();
    only_problem(&ctl).1
}

#[compio_sim::test]
async fn test_a_disk_that_another_node_has_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let _first = start(&store, &[1]).await;
    let error = refused(&store, shelf(1)).await;
    let Error::Meta(ouroblob_meta::Error::ShelfClaimed { node, .. }) = *error else { panic!("{error}") };
    assert_eq!(node, NODE);
}

#[compio_sim::test]
async fn test_only_the_first_of_two_directories_on_one_disk_is_used() {
    let store = MemoryStore::new();
    plug_as(1, 7).await;
    plug_as(2, 7).await;
    let (_, ctl) = start(&store, &[1, 2]).await;
    assert_eq!(ids(&ctl), [1]);
    let (dir, error) = only_problem(&ctl);
    let Error::SameDisk { other, .. } = &*error else { panic!("{error}") };
    assert_eq!((dir, other), (PathBuf::from("/disk2"), &PathBuf::from("/disk1")));
}

#[compio_sim::test]
async fn test_an_unknown_disk_is_left_alone_if_the_cluster_says_so() {
    let store = MemoryStore::new();
    plug(1).await;
    let meta = store.connect();
    meta.set_setting(AUTO_REGISTER_SHELVES, false).await.expect("sets it");
    let error = refused(&store, shelf(1)).await;
    assert!(matches!(*error, Error::NotRegistered { uuid, .. } if uuid == Uuid::from_u128(1)), "{error}");
    assert_eq!(meta.find_shelf(Uuid::from_u128(1)).await.expect("reads it"), None);
    assert!(compio::fs::metadata("/disk1").await.is_err(), "nothing is created");
}

#[compio_sim::test]
async fn test_a_disk_of_another_kind_or_a_removed_one_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store, &[1]).await;
    meta.end_session();
    let error = refused(&store, ShelfOptions { disk: Disk::Hdd, ..shelf(1) }).await;
    assert!(matches!(*error, Error::WrongDisk { registered: Disk::Ssd, .. }), "{error}");
    meta.set_shelf_state(Uuid::from_u128(1), ShelfState::Removed).await.expect("removes it");
    let error = refused(&store, shelf(1)).await;
    assert!(matches!(*error, Error::Removed { shelf } if shelf.get() == 1), "{error}");
}

#[compio_sim::test]
async fn test_a_disk_that_lost_its_data_is_refused() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store, &[1]).await;
    meta.end_session();
    compio::fs::rename("/disk1", "/elsewhere").await.expect("moves it");
    let error = refused(&store, shelf(1)).await;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::Missing { .. })), "{error}");
}

#[compio_sim::test]
async fn test_a_disk_with_data_of_another_cluster_is_refused() {
    let first = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (_, ctl) = start(&first, &[1, 2]).await;
    for shelf in ctl.shelves() {
        shelf.new_volume().await.expect("creates one");
    }
    drop(ctl);
    // Each gets the id 1 now, which only the first one had before
    let error = refused(&MemoryStore::new(), shelf(1)).await;
    assert!(matches!(*error, Error::Foreign { .. }), "{error}");
    let error = refused(&MemoryStore::new(), shelf(2)).await;
    assert!(matches!(*error, Error::Shelf(ouroblob_shelf::Error::Mismatch { .. })), "{error}");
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
    start(&MemoryStore::new(), disks).await.1
}

#[compio_sim::test]
async fn test_a_volume_goes_where_the_fewest_are_written_then_where_most_is_free() {
    let ctl = start_with_disks(&[1, 2, 3]).await;
    for (shelf, gib) in ctl.shelves().iter().zip([10, 30, 20]) {
        shelf.set_free_bytes(gib * GIB);
    }
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 7), [2, 3, 1, 2, 3, 1, 2]);
    // One is given up, and another one is created and then closed
    drop(reserved.remove(1));
    let volume = reserved.remove(1).new_volume().await.expect("creates it");
    assert_eq!(reserve(&ctl, &mut reserved, 1), [3]);
    volume.close().await.expect("closes it");
    assert_eq!(reserve(&ctl, &mut reserved, 1), [1]);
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
async fn test_a_volume_needs_the_right_kind_of_disk() {
    plug(1).await;
    plug(2).await;
    let mut options = options(&[1, 2]);
    options.shelves[1].disk = Disk::Hdd;
    let ctl = Ctl::start(MemoryStore::new().connect(), options).await.expect("starts");
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 3), [1, 1, 1]);
    assert_eq!(ctl.reserve(Disk::Hdd).expect("has one").shelf().info().id.get(), 2);
}

#[compio_sim::test]
async fn test_no_volume_goes_to_a_disk_that_fails() {
    let ctl = start_with_disks(&[1, 2]).await;
    let mut reserved = Vec::new();
    assert_eq!(reserve(&ctl, &mut reserved, 1), [1]);
    compio_sim::fs::Disk::current().fail_at(1, 5, compio_sim::fs::OpFilter::any());
    assert!(reserved.remove(0).new_volume().await.is_err(), "the disk fails");
    assert_eq!(reserve(&ctl, &mut reserved, 3), [2, 2, 2]);
    assert_no_shelf(&ctl, Disk::Hdd);
}

#[compio_sim::test]
async fn test_no_volume_goes_to_a_shelf_that_is_being_emptied() {
    let store = MemoryStore::new();
    plug(1).await;
    let (meta, _) = start(&store, &[1]).await;
    meta.set_shelf_state(Uuid::from_u128(1), ShelfState::Draining).await.expect("changes it");
    meta.end_session();
    let (meta, ctl) = start(&store, &[1]).await;
    assert_eq!(ids(&ctl), [1]);
    assert_no_shelf(&ctl, Disk::Ssd);
    let record = meta.find_shelf(Uuid::from_u128(1)).await.expect("reads it").expect("is there");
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
    let (meta, ctl) = start(store, disks).await;
    let ctl = Rc::new(ctl);
    let task = compio::runtime::spawn({
        let ctl = ctl.clone();
        async move { ctl.run().await }
    });
    Process { meta, ctl, task }
}

fn assert_claimed(store: &MemoryStore, shelves: &[u64]) {
    assert_eq!(store.node(NODE).expect("the node is claimed").zone, "a");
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
    process.ctl.reserve(Disk::Ssd).expect("has room").new_volume().await.expect("creates it");
    store.set_away(false);
    sleep(SOON).await;
    assert_claimed(&store, &[1, 2]);
}

#[compio_sim::test]
async fn test_a_node_stops_if_another_process_has_taken_its_id() {
    let store = MemoryStore::new();
    let process = run(&store, &[1]).await;
    process.meta.end_session();
    store.connect().claim_node(NODE, NodeRecord::default()).await.expect("is free");
    let error = process.task.await.expect("doesn't panic");
    assert!(matches!(error, Error::Meta(ouroblob_meta::Error::NodeClaimed { node: NODE })), "{error}");
}

#[compio_sim::test]
async fn test_a_shelf_that_another_node_has_taken_is_not_used_any_more() {
    let store = MemoryStore::new();
    let process = run(&store, &[1, 2]).await;
    process.meta.end_session();
    let other = NodeId::new(2);
    store.connect().claim_shelf(ShelfId::new(1), other).await.expect("is free");
    sleep(SOON).await;
    assert_eq!(ids(&process.ctl), [2]);
    let error = only_problem(&process.ctl).1;
    assert!(matches!(*error, Error::Meta(ouroblob_meta::Error::ShelfClaimed { node, .. }) if node == other));
    assert_claimed(&store, &[2]);
    assert_eq!(store.shelf_owner(ShelfId::new(1)), Some(other));
}
