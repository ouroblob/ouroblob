//! Space is freed, and nothing is lost by it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join_all;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfState;

use crate::group::rounds;
use crate::node::FLUSH;
use crate::node::Sick;
use crate::nodes::Hook;
use crate::nodes::RemoteNodes;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

/// The volumes that the nodes have.
async fn volumes(scene: &Scene) -> BTreeSet<VolumeKey> {
    let mut volumes = BTreeSet::new();
    for node in scene.nodes() {
        volumes.extend(node.volumes().await.expect("it runs").into_iter().map(|volume| volume.key));
    }
    volumes
}

#[compio_sim::test]
async fn test_the_space_of_deleted_objects_is_freed_and_nothing_else() {
    let scene = Scene::new(4).await;
    for index in 0..12 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    let before = volumes(&scene).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    for index in 0..11 {
        scene.delete(&format!("{index}")).await;
    }
    // Too young
    let numbers = compactor.round().await.expect("works");
    assert_eq!((numbers.volumes_read, numbers.volumes_freed), (0, 0), "{numbers}");
    sleep(61 * SECOND).await;
    // Somebody may still read what was looked up a moment ago
    for _ in 0..3 {
        let numbers = compactor.round().await.expect("works");
        assert_eq!(numbers.volumes_freed, 0, "{numbers}");
        sleep(5 * SECOND).await;
    }
    let numbers = rounds(&compactor, 60).await;
    let freed: u64 = numbers.iter().map(|numbers| numbers.volumes_freed).sum();
    let used: BTreeSet<_> = scene.check(3).await.into_iter().map(VolumeKey::from).collect();
    let left = volumes(&scene).await;
    assert_eq!(freed as usize, before.difference(&left).count());
    assert!(before.intersection(&left).all(|volume| used.contains(volume)), "{left:?}");
    assert!(freed > 5, "{freed}");
}

#[compio_sim::test]
async fn test_nothing_is_freed_while_the_catalog_fails() {
    let scene = Scene::new(4).await;
    for index in 0..4 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    for node in scene.nodes() {
        node.close().await;
    }
    // The catalog can only be reached until chunks are listed
    let store = scene.store.connect();
    let broken = store.clone();
    let after = Hook::new(move |call, _| {
        if call == "chunk_list" {
            broken.set_away(true);
        }
        Duration::ZERO
    });
    let nodes = RemoteNodes { after, ..scene.client.nodes.clone() };
    let catalog = MemoryCatalog::new(store.clone());
    let compactor =
        Compactor::new(catalog, scene.store.connect(), nodes, options()).expect("the times are right");
    let volumes = volumes(&scene).await.len() as u64;
    for round in 0..30 {
        sleep(5 * SECOND).await;
        store.set_away(false);
        let numbers = compactor.round().await.expect("the nodes are found");
        assert_eq!((numbers.volumes_freed, numbers.bytes_moved), (0, 0), "{numbers}");
        // An error says nothing about what is used, so it looks again and again
        if round > 12 {
            assert!((1..=volumes).contains(&numbers.volumes_read), "{numbers}");
        }
    }
    store.set_away(false);
    compactor.round().await.expect("works");
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_the_data_of_the_slowest_writer_stays() {
    let scene = Scene::new(4).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    let etag = scene.client.object_put_after("slow", Duration::ZERO, async {
        for node in scene.nodes() {
            node.close().await;
        }
        // Longer than unused data stays
        for _ in 0..29 {
            compactor.round().await.expect("works");
            sleep(SECOND).await;
        }
    });
    let etag = etag.await.expect("works");
    let object = scene.client.object_get("slow").await.expect("it is there");
    let chunks = scene.client.chunks("slow", &object).await.expect("it is there");
    scene.client.chunks_check(&chunks, &etag).await.expect("its data is there");
}

/// Kills nodes, or cuts their power, and starts them, one at a time.
async fn trouble(scene: &Scene) {
    loop {
        // What the last one may have lost is on the disks of others before this one
        sleep(FLUSH + SECOND * below(60) as u32).await;
        let node = &scene.nodes()[below(scene.nodes().len() as u64) as usize];
        if chance(0.5) {
            node.cut_power().await;
        } else {
            node.kill();
            if chance(0.3) {
                node.tear().await;
            }
        }
        sleep(SECOND * below(15) as u32).await;
        // The store notices it later, or not before it is back
        node.end_session();
        if chance(0.3) {
            sleep(SECOND * below(60) as u32).await;
        }
        node.start().await;
    }
}

/// Lets one node hang and another one fail all writes, for a while each.
async fn sickness(scene: &Scene) {
    loop {
        sleep(SECOND * below(100) as u32).await;
        let first = below(scene.nodes().len() as u64) as usize;
        let second = (first + 1) % scene.nodes().len();
        scene.nodes()[first].sick.set(Sick::Hangs);
        scene.nodes()[second].sick.set(Sick::FailsWrites);
        sleep(SECOND * below(300) as u32).await;
        scene.nodes().iter().for_each(|node| node.sick.set(Sick::Nothing));
    }
}

/// Takes one node after the other out of service for a while. Nothing must need its shelf once
/// the compactor says so.
async fn service(scene: &Scene) {
    loop {
        sleep(SECOND * below(100) as u32).await;
        let node = &scene.nodes()[below(scene.nodes().len() as u64) as usize];
        node.change_state(ShelfState::Draining).await;
        for _ in 0..below(150) {
            sleep(5 * SECOND).await;
            if node.state().await == ShelfState::Drained {
                assert_eq!(scene.listed_on(node.shelf_id()).await, [], "node {}", node.id);
            }
        }
        node.change_state(ShelfState::Active).await;
    }
}

#[compio_sim::test]
async fn test_nothing_is_lost_whatever_happens() {
    // Few enough that there can't always be groups, and so small that data moves between disks
    let scene = Scene::with_disks(5 + below(4), 1 << 20).await;
    // Whoever has written it is told so once two copies are there, maybe not on disk
    scene.client.is_lazy.set(true);
    // Small ones, so that many are made
    let group_volume = (8 << 10) << below(4);
    let options = CompactorOptions { group_volume, check_interval: 200 * SECOND, ..options() };
    let compactors = scene.spawn_compactors(options, 0.02);
    let names: Vec<_> = (0..6).map(|index| format!("object{index}")).collect();
    let readers: Vec<_> = names
        .iter()
        .map(|name| {
            let (scene, name) = (scene.clone(), name.clone());
            spawn(async move { scene.read(&name).await })
        })
        .collect();
    let node_trouble = {
        let scene = scene.clone();
        spawn(async move { trouble(&scene).await })
    };
    let sick = {
        let scene = scene.clone();
        spawn(async move { sickness(&scene).await })
    };
    let services = {
        let scene = scene.clone();
        spawn(async move { service(&scene).await })
    };
    let changes = {
        let scene = scene.clone();
        spawn(async move {
            // Some groups become copies, and others get more parity
            loop {
                sleep(SECOND * below(300) as u32).await;
                let parity = below(3) as u32;
                scene.store.connect().config_set(GROUP_PARITY, parity).await.expect("the store works");
            }
        })
    };
    join_all(names.iter().map(|name| scene.write(name, 15))).await;
    drop((changes, sick, services));
    drop(readers);
    drop(node_trouble);
    drop(compactors);
    for node in scene.nodes() {
        node.sick.set(Sick::Nothing);
        node.kill();
        node.start().await;
        node.change_state(ShelfState::Active).await;
    }

    scene.abort_uploads().await;
    let (_, compactor) = scene.compactor(options, 0.0);
    // In the end, there is nothing left to do
    let mut quiet = 0;
    for _ in 0..500 {
        sleep(5 * SECOND).await;
        let numbers = compactor.round().await.expect("works");
        quiet += 1;
        if (numbers.bytes_moved, numbers.volumes_freed, numbers.copies_made) != (0, 0, 0) {
            quiet = 0;
        }
        if quiet == 30 {
            break;
        }
    }
    assert_eq!(quiet, 30, "it goes on forever");
    let mut used: BTreeSet<_> = scene.check(3).await.into_iter().map(VolumeKey::from).collect();
    for group in scene.client.catalog.group_list().await.expect("the store works") {
        let keys = group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume });
        let keys: Vec<_> = keys.collect();
        assert!(keys.iter().any(|key| used.contains(key)), "nothing uses {group:?}");
        used.extend(keys);
    }
    for node in scene.nodes() {
        node.close().await;
    }
    let left = volumes(&scene).await;
    assert!(left.is_superset(&used));
    // The last volume of each node was too young, or was still open
    assert!(left.len() <= used.len() + scene.nodes().len(), "{left:?} are left, but {used:?} are used");
}

/// Two volumes with copies of the same chunks are emptied at the same time, and only one node
/// has room for both.
#[compio_sim::test]
async fn test_two_copies_never_move_to_different_disks_of_one_node() {
    let scene = Scene::new(5).await;
    let nodes = scene.nodes();
    // Node 3 has two disks, and none has anything yet
    nodes[3].lose();
    nodes[4].lose();
    for index in 0..20 {
        scene.put(&format!("{index}"), Duration::ZERO).await;
    }
    let placed = scene.check(3).await;
    assert!(placed.iter().all(|offset| offset.shelf.get() <= 3));
    for index in 1..20 {
        scene.delete(&format!("{index}")).await;
    }
    nodes[3].start().await;
    nodes[4].owner.set(nodes[3].id);
    nodes[4].start().await;
    for node in &nodes[..3] {
        node.close().await;
        node.free_bytes.set(0);
        node.kill();
        node.start().await;
    }
    // Also a volume that is full of the only object that is left
    let options = CompactorOptions { max_used: 1.01, ..options() };
    let (_, compactor) = scene.compactor(options, 0.0);
    sleep(61 * SECOND).await;
    for _ in 0..20 {
        compactor.round().await.expect("works");
        sleep(5 * SECOND).await;
        let mut on_last = BTreeMap::new();
        for (owner, chunk) in scene.chunks("0").await {
            let on_node = chunk.offsets.iter().filter(|offset| offset.shelf.get() > 3).count();
            on_last.insert((owner.to_string(), chunk.crc32c), on_node);
        }
        assert!(on_last.values().all(|count| *count <= 1), "{on_last:?}");
    }
    let left = scene.check(3).await;
    assert!(left.iter().any(|offset| offset.shelf.get() > 3), "nothing has moved");
}

#[compio_sim::test]
async fn test_it_refuses_times_that_would_lose_data() {
    let store = MemoryStore::new();
    let nodes = Scene::new(1).await.client.nodes.clone();
    for (min_age, is_fine) in [(60, true), (59, false), (0, false)] {
        let options = CompactorOptions { min_age: min_age * SECOND, ..options() };
        let catalog = MemoryCatalog::new(store.connect());
        let result = Compactor::new(catalog, store.connect(), nodes.clone(), options);
        assert_eq!(result.is_ok(), is_fine, "{min_age}: {result:?}");
    }
}

#[compio_sim::test]
async fn test_a_volume_with_a_torn_end_is_freed_once_no_record_lists_it() {
    let scene = Scene::new(3).await;
    let names: Vec<_> = (0..4).map(|index| format!("{index}")).collect();
    for name in &names {
        scene.put(name, Duration::ZERO).await;
    }
    scene.upload("upload").await;
    let node = &scene.nodes()[0];
    node.kill();
    let torn = VolumeKey { shelf: node.shelf_id(), volume: node.tear().await.expect("there is one") };
    node.start().await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    scene.abort_uploads().await;
    // It is there as long as something in it is used
    let check = async || {
        for _ in 0..40 {
            sleep(5 * SECOND).await;
            compactor.round().await.expect("works");
        }
        let is_used = scene.check(3).await.into_iter().any(|offset| VolumeKey::from(offset) == torn);
        assert_eq!(volumes(&scene).await.contains(&torn), is_used);
    };
    check().await;
    for name in &names {
        scene.delete(name).await;
    }
    check().await;
    scene.delete("upload").await;
    check().await;
}
