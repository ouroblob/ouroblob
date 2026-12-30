use compio_sim::fs::CrashPoint;
use compio_sim::fs::OpFilter;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;
use crate::shelf::Shelf;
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
