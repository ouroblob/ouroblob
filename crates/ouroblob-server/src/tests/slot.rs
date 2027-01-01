use ouroblob_shelf::ShelfOptions;
use ouroblob_types::Disk;

use super::*;

/// Opens a shelf with this UUID, and writes a chunk to its first volume.
async fn shelf(uuid: u128, data: &'static [u8]) -> (tempfile::TempDir, Shelf, Offset) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (id, uuid) = (ShelfId::new(1), Uuid::from_u128(uuid));
    let options = ShelfOptions { id, uuid, disk: Disk::Ssd, create: true };
    let shelf = Shelf::open(dir.path().join("disk"), options).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates it");
    let written = volume.write(Bytes::new(), Bytes::from_static(data), crc32c::crc32c(data)).await;
    (dir, shelf, written.expect("writes it"))
}

#[compio::test]
async fn test_another_disk_with_the_same_id_has_volumes_of_its_own() {
    let (_first_dir, first, offset) = shelf(1, b"first").await;
    let (_second_dir, second, second_offset) = shelf(2, b"other").await;
    assert_eq!(offset, second_offset);
    let reader = SlotReader::new();
    for (shelf, data, other) in [(first, b"first", b"other"), (second, b"other", b"first")] {
        reader.set_shelves(vec![shelf]);
        let read = reader.read(offset, crc32c::crc32c(data), 0, 0).await;
        assert_eq!(read.expect("reads it"), data.as_slice());
        reader.read(offset, crc32c::crc32c(other), 0, 0).await.expect_err("is not on this disk");
    }
}

#[compio::test]
async fn test_a_deleted_volume_does_not_stay_open() {
    let (_dir, shelf, offset) = shelf(1, b"first").await;
    let other = shelf.volume_create().await.expect("creates it");
    let written = other.write(Bytes::new(), Bytes::from_static(b"other"), crc32c::crc32c(b"other")).await;
    let kept = written.expect("writes it");
    let reader = SlotReader::new();
    reader.set_shelves(vec![shelf.clone()]);
    for (offset, data) in [(offset, b"first"), (kept, b"other")] {
        reader.read(offset, crc32c::crc32c(data), 0, 0).await.expect("reads it");
    }
    reader.close_deleted();
    assert_eq!(reader.volumes.borrow().len(), 2);
    shelf.volume_delete(offset.volume).await.expect("nobody writes to it any more");
    reader.close_deleted();
    let open: Vec<_> = reader.volumes.borrow().iter().map(|((_, id), _)| *id).collect();
    assert_eq!(open, [kept.volume]);
}
