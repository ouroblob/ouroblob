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

fn options(disks: &[u32]) -> NodeOptions {
    let shelf = |number| ShelfOptions { dir: format!("/disk{number}").into(), disk: Disk::Ssd };
    NodeOptions { id: NODE, zone: "a".into(), shelves: disks.iter().map(shelf).collect() }
}

/// Starts a process that has these disks. It ends with its session.
async fn start(store: &MemoryStore, disks: &[u32]) -> (MemoryMeta, Ctl<MemoryMeta>) {
    let meta = store.connect();
    let ctl = Ctl::start(meta.clone(), options(disks)).await.expect("starts");
    (meta, ctl)
}

/// The ids of the shelves that can be used.
fn ids(ctl: &Ctl<MemoryMeta>) -> Vec<u64> {
    ctl.shelves().map(|shelf| shelf.info().id.get()).collect()
}

#[compio_sim::test]
async fn test_new_disks_are_registered_opened_and_claimed() {
    let store = MemoryStore::new();
    plug(1).await;
    plug(2).await;
    let (_, ctl) = start(&store, &[1, 2]).await;
    assert_eq!(ids(&ctl), [1, 2]);
    assert_eq!(ctl.problems().count(), 0);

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
    let volume = ctl.shelves().nth(1).expect("has two").new_volume().await.expect("creates one").id();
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
    ctl.shelves().next().expect("has two").open_volume(volume).await.expect("came with its disk");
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
    let problems: Vec<_> = ctl.problems().collect();
    let [(dir, Error::Shelf(ouroblob_shelf::Error::Io { .. }))] = problems[..] else {
        panic!("{problems:?}")
    };
    assert_eq!(dir, &PathBuf::from("/disk1"));
}
