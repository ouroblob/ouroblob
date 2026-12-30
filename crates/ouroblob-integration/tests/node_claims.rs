//! A node that can't claim everything again.
#![cfg(compio_sim)]

use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use ouroblob_integration::RemoteMeta;
use ouroblob_integration::node_options;
use ouroblob_integration::plug;
use ouroblob_integration::unplug;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::ShelfState;
use ouroblob_node::Ctl;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

const NODE: NodeId = NodeId::new(1);

#[compio_sim::test]
async fn test_a_claim_without_an_answer_holds_up_no_other() {
    let store = MemoryStore::new();
    let dirs = ["/ouroblob/disk1", "/ouroblob/disk2", "/ouroblob/disk3", "/ouroblob/disk4"];
    for (dir, uuid) in dirs.iter().zip(1..) {
        plug(dir, uuid, Disk::Ssd).await.expect("the disk works");
    }
    let session = store.connect();
    let meta = RemoteMeta::new(session.clone(), Rc::default());
    let options = node_options(NODE.get());
    let ctl = Ctl::start(meta.clone(), options).await.expect("starts");
    let run = compio::runtime::spawn(async move { ctl.run().await });
    let owners = || [1, 2, 3, 4].map(|shelf| store.shelf_owner(ShelfId::new(shelf)));

    meta.leave_unanswered(&[1, 2, 3].map(ShelfId::new));
    session.end_session();
    sleep(Duration::from_secs(11)).await;
    assert_eq!(owners(), [None, None, None, Some(NODE)]);
    // The claims that wait for an answer give up after 30 seconds, all at once, and
    // then the node goes on
    sleep(Duration::from_secs(31)).await;
    assert!(store.node_stats(NODE).is_some(), "the node was not reported");
    meta.leave_unanswered(&[]);
    sleep(Duration::from_secs(10)).await;
    assert_eq!(owners(), [Some(NODE); 4]);
    drop(run);
}

#[compio_sim::test]
async fn test_a_shelf_that_comes_back_while_it_is_given_up_keeps_its_claim() {
    let shelf = ShelfId::new(1);
    let store = MemoryStore::new();
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    let meta = RemoteMeta::new(store.connect(), Rc::default());
    let ctl = Rc::new(Ctl::start(meta.clone(), node_options(NODE.get())).await.expect("starts"));
    let running = ctl.clone();
    let run = compio::runtime::spawn(async move { running.run().await });

    meta.slow_down_release();
    unplug("/ouroblob/disk1", 1).await.expect("the disk works");
    while !ctl.shelves().is_empty() {
        sleep(Duration::from_secs(1)).await;
    }
    // Now the claim is about to be given up, which takes 30 seconds
    sleep(Duration::from_secs(11)).await;
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    let mut used = 0;
    for _ in 0..100 {
        sleep(Duration::from_secs(1)).await;
        if !ctl.shelves().is_empty() {
            used += 1;
            assert_eq!(store.shelf_owner(shelf), Some(NODE), "it is used without a claim");
        }
    }
    assert!(used > 50, "it was used for only {used} seconds");
    drop(run);
}

#[compio_sim::test]
async fn test_a_claim_that_arrives_late_is_given_up() {
    let shelf = ShelfId::new(1);
    let store = MemoryStore::new();
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    let meta = RemoteMeta::new(store.connect(), Rc::default());
    let ctl = Ctl::start(meta.clone(), node_options(NODE.get())).await.expect("starts");
    let run = compio::runtime::spawn(async move { ctl.run().await });
    let unplugged = async || {
        unplug("/ouroblob/disk1", 1).await.expect("the disk works");
        // Until the node has given it up
        sleep(Duration::from_secs(60)).await;
        assert_eq!(store.shelf_owner(shelf), None);
    };
    unplugged().await;

    // Now the disk is gone again before its claim arrives
    meta.delay_claims(Some(Duration::from_secs(105)));
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    sleep(Duration::from_secs(25)).await;
    unplugged().await;
    meta.delay_claims(None);
    while store.shelf_owner(shelf).is_none() {
        sleep(Duration::from_secs(1)).await;
    }
    sleep(Duration::from_secs(60)).await;
    // Another node can have it
    assert_eq!(store.shelf_owner(shelf), None);
    drop(run);
}

#[compio_sim::test]
async fn test_a_disk_that_was_wiped_is_not_new_because_a_record_is_old() {
    let store = MemoryStore::new();
    let uuid = Uuid::from_u128(1);
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    let new = NewShelf {
        uuid,
        disk: Disk::Ssd,
        zone: "a".into(),
        capacity_bytes: 1 << 40,
        filesystem: String::new(),
        device: String::new(),
        serial: String::new(),
    };
    let session = store.connect();
    let registered = session.shelf_register(new).await.expect("registers it");
    // Another node has used it since, and then all of its files were deleted
    let active = session.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active);
    active.await.expect("changes it");
    let meta = RemoteMeta::new(session, Rc::default());
    meta.remember(registered);
    let ctl = Ctl::start(meta, node_options(NODE.get())).await.expect("starts");
    let problems = ctl.problems();
    assert!(problems.len() == 1 && ctl.shelves().is_empty(), "{problems:?}");
    let error = problems[0].1.to_string();
    assert!(error.contains("shelf 1 is missing"), "{error}");
}

/// Clients find a node as soon as it is claimed.
#[compio_sim::test]
async fn test_a_node_that_was_away_knows_its_shelves_before_it_is_found_again() {
    let store = MemoryStore::new();
    plug("/ouroblob/disk1", 1, Disk::Ssd).await.expect("the disk works");
    let session = store.connect();
    let meta = RemoteMeta::new(session.clone(), Rc::default());
    let ctl = Rc::new(Ctl::start(meta, node_options(NODE.get())).await.expect("starts"));
    let running = ctl.clone();
    let run = compio::runtime::spawn(async move { running.run().await });
    let uuid = Uuid::from_u128(1);
    for (from, to) in [(ShelfState::Active, ShelfState::Draining), (ShelfState::Draining, ShelfState::Active)]
    {
        session.set_away(true);
        session.end_session();
        sleep(Duration::from_millis(below(100_000))).await;
        store.connect().shelf_set_state(uuid, from, to).await.expect("changes it");
        session.set_away(false);
        while store.node(NODE).is_none() {
            sleep(Duration::from_micros(100)).await;
        }
        assert_eq!(ctl.shelves_closed().contains(&uuid), to == ShelfState::Draining);
    }
    drop(run);
}
