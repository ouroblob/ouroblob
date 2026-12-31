use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::NewShelf;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;

use super::*;

const NODE: NodeId = NodeId::new(7);

/// A node with the shelves 1 and 2.
async fn node(store: &MemoryStore) -> MemoryMeta {
    let meta = store.connect();
    for number in 1..=2 {
        let shelf = NewShelf {
            uuid: Uuid::from_u128(number),
            disk: Disk::Ssd,
            zone: String::new(),
            capacity_bytes: 10 << 30,
            filesystem: "ext4".to_owned(),
            device: "vda2".to_owned(),
            serial: String::new(),
        };
        let shelf = meta.shelf_register(shelf).await.expect("works");
        let (from, to) = (ShelfState::Registered, ShelfState::Active);
        meta.shelf_set_state(shelf.shelf.uuid, from, to).await.expect("it is new");
        meta.shelf_claim(shelf.id, NODE).await.expect("it is free");
    }
    meta
}

async fn states(meta: &MemoryMeta) -> Vec<ShelfState> {
    meta.shelf_records().await.expect("works").found.iter().map(|(shelf, _)| shelf.state).collect()
}

#[compio::test]
async fn test_a_shelf_or_a_whole_node_goes_out_of_service_and_back() {
    use ShelfState::*;
    let meta = node(&MemoryStore::new()).await;
    let (one, all) = (Which::Shelf(ShelfId::new(2)), Which::Node(NODE));
    for (task, expected) in [
        (Task::Drain(one), [Active, Draining]),
        (Task::Drain(all), [Draining, Draining]),
        (Task::Undrain(one), [Draining, Active]),
        (Task::Undrain(all), [Active, Active]),
    ] {
        // The second time changes nothing
        for _ in 0..2 {
            work(&meta, task).await.expect("works");
            assert_eq!(states(&meta).await, expected);
        }
    }
    for which in [Which::Shelf(ShelfId::new(3)), Which::Node(NodeId::new(3))] {
        work(&meta, Task::Drain(which)).await.expect_err("there is none");
    }
}

#[compio::test]
async fn test_no_shelf_is_drained_before_an_upgrade_is_finished() {
    let meta = node(&MemoryStore::new()).await;
    meta.config_set(CLUSTER_FORMAT, 1).await.expect("works");
    let which = Which::Shelf(ShelfId::new(1));
    let error = work(&meta, Task::Drain(which)).await.expect_err("0.1.0 may still run").to_string();
    assert!(error.contains("finish-upgrade"), "{error}");
    assert_eq!(states(&meta).await, [ShelfState::Active; 2]);
    meta.config_set(CLUSTER_FORMAT, 2).await.expect("works");
    work(&meta, Task::Drain(which)).await.expect("works");
}

#[compio::test]
async fn test_only_a_drained_shelf_is_forgotten() {
    use ShelfState::*;
    let meta = node(&MemoryStore::new()).await;
    let forget = |shelf| Task::Forget(ShelfId::new(shelf));
    work(&meta, forget(1)).await.expect_err("it is in use");
    work(&meta, Task::Drain(Which::Node(NODE))).await.expect("works");
    work(&meta, forget(1)).await.expect_err("it is not empty yet");
    meta.shelf_set_state(Uuid::from_u128(1), Draining, Drained).await.expect("it is draining");
    work(&meta, forget(1)).await.expect("it is empty");
    work(&meta, forget(1)).await.expect("it is done already");
    assert_eq!(states(&meta).await, [Removed, Draining]);
    work(&meta, Task::Undrain(Which::Shelf(ShelfId::new(1)))).await.expect_err("it is gone for good");
}

#[compio::test]
async fn test_all_shelves_are_listed() {
    let meta = node(&MemoryStore::new()).await;
    work(&meta, Task::Drain(Which::Shelf(ShelfId::new(1)))).await.expect("works");
    let list = work(&meta, Task::List).await.expect("works");
    let lines: Vec<_> = list.lines().collect();
    assert_eq!(lines.len(), 3, "{list}");
    let start = "1       draining    7       10 GiB    SSD vda2 00000000-";
    assert!(lines[1].starts_with(start), "{list}");
}
