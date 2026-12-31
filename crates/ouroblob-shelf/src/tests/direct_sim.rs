use std::time::Duration;
use std::time::Instant;

use compio::io::AsyncWriteAtExt;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;
use crate::shelf::ShelfOptions;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
const EIO: i32 = 5;
const CHUNKS: usize = 3;

fn chunk() -> Bytes {
    vec![9; 700_000].into()
}

async fn work(shelf: &Shelf) -> Result<VolumeId, Error> {
    let mut writer = shelf.volume_reserve().data_writer().await?;
    for _ in 0..CHUNKS {
        writer.write(Bytes::new(), chunk(), crc32c::crc32c(&chunk())).await?;
    }
    let id = writer.id();
    writer.close().await?;
    Ok(id)
}

/// Checks that a volume is there and whole if it was closed, or else that there is none,
/// or it is whole as well.
async fn check(shelf: &Shelf, closed: Option<VolumeId>) {
    let volumes = shelf.volume_list().await.expect("lists them");
    assert!(closed.is_none_or(|id| volumes.iter().any(|volume| volume.id == id)), "it is lost");
    for info in volumes {
        assert!(info.closed);
        let volume = shelf.volume_open(info.id).await.expect("opens it");
        let mut chunks = volume.chunks_with_data().await;
        for _ in 0..CHUNKS {
            let found = chunks.next().await.expect("all are there").expect("they are whole");
            assert_eq!(found.data, Some(chunk()));
        }
        assert!(chunks.next().await.is_none());
    }
}

#[compio_sim::test]
async fn test_a_volume_is_whole_or_not_there_after_a_power_cut() {
    let disk = compio_sim::fs::Disk::current();
    for n in 1.. {
        let dir = format!("/shelf-{n}");
        let shelf = Shelf::open(&dir, OPTIONS).await.expect("creates it");
        disk.crash_at(n, CrashPoint::After, OpFilter::any());
        let closed = work(&shelf).await.ok();
        if !disk.is_crashed() {
            disk.stop_failing();
            assert!(n > 10, "only {n} operations");
            break;
        }
        disk.restart();
        drop(shelf);
        let shelf = Shelf::open(&dir, ShelfOptions { create: false, ..OPTIONS }).await.expect("opens it");
        check(&shelf, closed).await;
        let mut entries = compio::fs::read_dir(format!("{dir}/volumes")).await.expect("lists them");
        assert!(entries.all(|entry| !entry.file_name().to_string_lossy().ends_with(".new")));
    }
}

#[compio_sim::test]
async fn test_an_error_of_the_disk_is_reported_and_marks_the_shelf() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/counted", OPTIONS).await.expect("creates it");
    let before = disk.ops(&OpFilter::any());
    work(&shelf).await.expect("nothing fails");
    let ops = disk.ops(&OpFilter::any()) - before;
    for n in 1..=ops {
        let shelf = Shelf::open(format!("/shelf-{n}"), OPTIONS).await.expect("creates it");
        disk.fail_at(n, EIO, OpFilter::any());
        let error = work(&shelf).await.expect_err("an operation failed");
        assert!(shelf.load().failing, "operation {n}: {error}");
        check(&shelf, None).await;
    }
}

#[compio_sim::test]
async fn test_a_volume_that_nobody_waits_for_is_known_all_the_same() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    for kind in [DiskOp::DataSync, DiskOp::Link, DiskOp::Unlink, DiskOp::DirSync] {
        let mut writer = shelf.volume_reserve().data_writer().await.expect("the disk works");
        for _ in 0..CHUNKS {
            writer.write(Bytes::new(), chunk(), crc32c::crc32c(&chunk())).await.expect("the disk works");
        }
        let id = writer.id();
        disk.pause_at(1, Duration::from_secs(100), OpFilter::any().kinds([kind]));
        let close = compio::time::timeout(Duration::from_secs(60), writer.close());
        assert!(close.await.is_err(), "{kind:?}: the disk hangs");
        compio::time::sleep(Duration::from_secs(60)).await;
        assert!(shelf.volume_ids().contains(&id), "{kind:?}");
        check(&shelf, Some(id)).await;
        shelf.volume_delete(id).await.expect("it is like any other");
    }
}

#[compio_sim::test]
async fn test_a_volume_that_cannot_be_read_counts_as_such_until_it_can_be() {
    const LIMIT: Duration = Duration::from_secs(10);
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/unread", OPTIONS).await.expect("creates it");
    let mut ids = Vec::new();
    for _ in 0..40 {
        ids.push(work(&shelf).await.expect("nothing fails"));
    }
    let bad = format!("/unread/volumes/{}.vol", ids[7]);
    disk.latent_error(&bad, PAGE as u64, PAGE as u64).expect("it is there");
    assert!(shelf.volumes_unread(&ids, LIMIT).await.is_empty(), "nothing was wrong with the disk so far");
    disk.fail_at(1, EIO, OpFilter::any().kinds([DiskOp::Write]));
    assert!(shelf.stats().await.is_err() && shelf.load().failing);
    let unread = async || shelf.volumes_unread(&ids, LIMIT).await.into_iter().collect::<Vec<_>>();
    assert_eq!(unread().await, [ids[7]]);

    // The others never get their turn
    let reads = OpFilter::any().kinds([DiskOp::Read]);
    (1..1000).for_each(|n| disk.pause_at(n, 100 * LIMIT, reads.clone()));
    let started = Instant::now();
    assert_eq!(unread().await, [ids[7]]);
    assert!((LIMIT..2 * LIMIT).contains(&started.elapsed()), "{:?}", started.elapsed());
    disk.stop_failing();

    // This isn't the fault of the disk: too many files are open
    (1..1000).for_each(|n| disk.fail_at(n, 24, reads.clone()));
    assert_eq!(unread().await, [ids[7]]);
    disk.stop_failing();
    let mut file = compio::fs::OpenOptions::new().write(true).open(&bad).await.expect("opens it");
    file.write_all_at(vec![0; PAGE], PAGE as u64).await.0.expect("a new sector takes its place");
    assert!(unread().await.is_empty());
    // One that is deleted is of no interest any more
    disk.latent_error(&bad, PAGE as u64, PAGE as u64).expect("it is there");
    assert_eq!(unread().await, [ids[7]]);
    ids.remove(7);
    assert!(shelf.volumes_unread(&ids, LIMIT).await.is_empty());
}
