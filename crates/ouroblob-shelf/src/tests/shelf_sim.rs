use bytes::Bytes;
use compio_sim::fs::OpFilter;

use super::*;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
const EIO: i32 = 5;
const ENOSPC: i32 = 28;

/// All that is done to a volume that is written to.
async fn work(shelf: &Shelf) -> Result<(), Error> {
    let volume = shelf.new_volume().await?;
    let data = Bytes::from_static(b"meow");
    volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await?;
    volume.sync().await?;
    volume.close().await
}

#[compio_sim::test]
async fn test_a_shelf_is_failing_or_full_after_any_error_of_its_disk() {
    let disk = compio_sim::fs::Disk::current();
    let shelf = Shelf::open("/counted", OPTIONS).await.expect("creates it");
    let before = disk.ops(&OpFilter::any());
    work(&shelf).await.expect("nothing fails");
    let ops = disk.ops(&OpFilter::any()) - before;
    assert!(ops > 10, "only {ops} operations");
    assert!(!shelf.failing() && !shelf.full());

    for n in 1..=ops {
        for (code, failing) in [(EIO, true), (ENOSPC, false)] {
            let shelf = Shelf::open(format!("/shelf-{n}-{code}"), OPTIONS).await.expect("creates it");
            disk.fail_at(n, code, OpFilter::any());
            let error = work(&shelf.clone()).await.expect_err("an operation failed");
            assert_eq!((shelf.failing(), shelf.full()), (failing, !failing), "operation {n}: {error}");
            // It is up to the others to stop using it
            shelf.new_volume().await.expect("works again");
            assert_eq!(shelf.failing(), failing);
        }
    }
}

#[compio_sim::test]
async fn test_a_simulated_disk_has_the_space_that_the_test_says() {
    let shelf = Shelf::open("/shelf", OPTIONS).await.expect("creates it");
    assert_eq!(shelf.free_bytes().expect("knows it"), 1 << 40);
    shelf.clone().set_free_bytes(7);
    assert_eq!(shelf.free_bytes().expect("knows it"), 7);
    let stats = shelf.stats().await.expect("has some");
    assert_eq!((stats.free_bytes, stats.total_bytes), (7, 1 << 40));
}
