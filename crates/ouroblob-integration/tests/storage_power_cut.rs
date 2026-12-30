//! Loses power at every disk operation of a node that registers its disk, opens
//! the shelf on it, and writes chunks to two volumes. The next start must repair
//! what is left, with the same id, and find every chunk that was synced.
#![cfg(compio_sim)]

use bytes::Bytes;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::OpFilter;
use compio_sim::rand::below;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::ShelfState;
use ouroblob_shelf::Error;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_shelf::Volume;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

const DISK: ouroblob_types::Disk = ouroblob_types::Disk::Ssd;

#[derive(Default)]
struct Seen {
    shelf: Option<ShelfId>,
    synced: Vec<(Offset, Bytes)>,
}

fn new_shelf(uuid: Uuid) -> NewShelf {
    NewShelf {
        uuid,
        disk: DISK,
        zone: "a".into(),
        capacity_bytes: 1 << 40,
        filesystem: "ext4".into(),
        device: "vda2".into(),
        serial: String::new(),
    }
}

/// What a node does with a disk when it starts.
async fn start(store: &MemoryStore, dir: &str, uuid: Uuid) -> Result<Shelf, Error> {
    let meta = store.connect();
    let record = meta.shelf_register(new_shelf(uuid)).await.expect("the store works");
    let create = record.state == ShelfState::Registered;
    let shelf = Shelf::open(dir, ShelfOptions { id: record.id, uuid, disk: DISK, create }).await?;
    meta.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await.expect("the store works");
    meta.shelf_claim(record.id, NodeId::new(1)).await.expect("the last process has ended");
    // The simulated process ends with its work
    meta.end_session();
    Ok(shelf)
}

async fn write(volume: &Volume) -> Result<(Offset, Bytes), Error> {
    let data: Bytes = (0..below(100_000)).map(|_| below(256) as u8).collect();
    let offset = volume.write(Bytes::from_static(b"owner"), data.clone(), crc32c::crc32c(&data)).await?;
    Ok((offset, data))
}

async fn work(store: &MemoryStore, dir: &str, uuid: Uuid, seen: &mut Seen) -> Result<(), Error> {
    let shelf = start(store, dir, uuid).await?;
    seen.shelf = Some(shelf.info().id);
    for _ in 0..2 {
        let volume = shelf.volume_create().await?;
        for _ in 0..2 {
            let chunk = write(&volume).await?;
            volume.sync().await?;
            seen.synced.push(chunk);
        }
        // Only the closing puts this one on disk
        let chunk = write(&volume).await?;
        volume.close().await?;
        seen.synced.push(chunk);
    }
    Ok(())
}

async fn check(shelf: &Shelf, seen: &Seen) {
    if let Some(id) = seen.shelf {
        assert_eq!(shelf.info().id, id);
    }
    for (offset, data) in &seen.synced {
        let volume = shelf.volume_open(offset.volume).await.expect("the volume is there");
        assert_eq!(volume.read(*offset).await.expect("the chunk is there"), data, "{offset}");
    }
}

#[compio_sim::test]
async fn test_a_power_cut_at_any_time_is_repaired_by_the_next_start() {
    let disk = Disk::current();
    let store = MemoryStore::new();
    let before = disk.ops(&OpFilter::any());
    work(&store, "/counted", Uuid::from_u128(1), &mut Seen::default()).await.expect("nothing fails");
    let ops = disk.ops(&OpFilter::any()) - before;
    assert!(ops > 30, "only {ops} operations");

    let mut cuts = 0;
    for n in 1..=ops {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let dir = format!("/shelf-{n}-{point:?}");
            let uuid = Uuid::from_u128(u128::from(n) * 2 + 2 + point as u128);
            let mut seen = Seen::default();
            disk.crash_at(n, point, OpFilter::any());
            let _ = work(&store, &dir, uuid, &mut seen).await;
            if disk.is_crashed() {
                cuts += 1;
                disk.restart();
            } else {
                // It needed fewer operations this time
                disk.stop_failing();
                disk.power_loss();
            }

            let shelf = start(&store, &dir, uuid).await.expect("starts again");
            check(&shelf, &seen).await;
            // And it goes on as before
            let volume = shelf.volume_create().await.expect("creates one");
            assert!(seen.synced.iter().all(|(offset, _)| offset.volume < volume.id()), "an id is used again");
            let (offset, data) = write(&volume).await.expect("writes it");
            assert_eq!(volume.read(offset).await.expect("reads it"), data);
        }
    }
    assert!(cuts >= ops, "only {cuts} cuts");
}

#[compio_sim::test]
async fn test_a_shelf_that_lost_its_disk_is_not_created_again() {
    let store = MemoryStore::new();
    let uuid = Uuid::from_u128(1);
    drop(start(&store, "/shelf", uuid).await.expect("creates it"));
    let error = start(&store, "/empty", uuid).await.expect_err("the data is gone");
    assert!(matches!(error, Error::Missing { .. }), "{error}");
}
