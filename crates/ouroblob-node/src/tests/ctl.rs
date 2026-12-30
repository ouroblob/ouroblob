use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use super::*;

const NODE: NodeId = NodeId::new(1);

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
