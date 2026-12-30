use std::fs;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use super::*;
use crate::shelf::Shelf;
use crate::shelf::ShelfOptions;
use crate::volume_kind::VolumeKind;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

/// A shelf on a real disk, as only that can go past the page cache.
async fn shelf() -> (tempfile::TempDir, Shelf) {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).expect("a temporary directory");
    let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("creates it");
    (dir, shelf)
}

fn data(len: usize) -> Vec<u8> {
    (0..len).map(|at| (at * 7 + at / 251) as u8).collect()
}

/// Writes parity in pieces of that size.
async fn parity(shelf: &Shelf, bytes: &[u8], piece: usize) -> VolumeId {
    let mut writer = shelf.volume_reserve().parity_writer().await.expect("starts one");
    for piece in bytes.chunks(piece) {
        writer.write(piece).await.expect("writes it");
    }
    let id = writer.id();
    let len = writer.close().await.expect("closes it");
    let info = shelf.volume_info(id).await.expect("is there");
    assert_eq!((info.len, info.closed, info.kind), (len, true, VolumeKind::Parity));
    id
}

/// Checks ranges at all places that are special.
async fn check(volume: &RawVolume, expected: &[u8]) {
    let len = expected.len();
    assert_eq!(volume.len(), len as u64);
    for start in [0, 1, 4095, 4096, 65_535, 65_536, len / 2, len.saturating_sub(1), len, len + 5000] {
        for size in [0, 1, 4096, 70_000, len] {
            let read = volume.read(start as u64..(start + size) as u64).await.expect("reads it");
            let mut wanted = expected.get(start..).unwrap_or_default().to_vec();
            wanted.resize(size, 0);
            assert!(read == wanted, "{size} bytes at {start} of {len}");
        }
    }
}

#[compio::test]
async fn test_parity_is_read_as_it_was_written() {
    let (_dir, shelf) = shelf().await;
    for (len, piece) in [(0, 1), (1, 1), (65_536, 4096), (65_537, 7), (4096, 5000), (3_000_000, 1 << 20)] {
        let id = parity(&shelf, &data(len), piece).await;
        check(&shelf.volume_open_raw(id).await.expect("opens it"), &data(len)).await;
    }
}

#[compio::test]
async fn test_a_volume_with_chunks_is_read_as_its_file_is() {
    let (dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    let chunk = Bytes::from(data(200_000));
    writer.write(Bytes::new(), chunk.clone(), crc32c::crc32c(&chunk)).await.expect("writes it");
    let id = writer.id();
    writer.close().await.expect("closes it");
    let path = dir.path().join(format!("volumes/{id}.vol"));
    let content = fs::read(&path).expect("reads it");
    check(&shelf.volume_open_raw(id).await.expect("opens it"), &content).await;

    // As after a crash: it has no footer, and its last page is not full
    drop(shelf);
    fs::write(&path, &content[..150_001]).expect("cuts it off");
    let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("opens it");
    let volume = shelf.volume_open_raw(id).await.expect("opens it");
    check(&volume, &content[..150_001]).await;
    fs::write(&path, &content[..100_000]).expect("cuts it off");
    let error = volume.read(90_000..110_000).await.expect_err("it is cut off");
    assert!(matches!(error, Error::Damaged { .. }), "{error}");
}

#[compio::test]
async fn test_damaged_parity_is_not_returned() {
    let (dir, shelf) = shelf().await;
    let id = parity(&shelf, &data(300_000), 300_000).await;
    let path = dir.path().join(format!("volumes/{id}.vol"));
    let mut content = fs::read(&path).expect("reads it");
    content[PAGE + 70_000] ^= 1;
    fs::write(&path, content).expect("writes it");
    let volume = shelf.volume_open_raw(id).await.expect("opens it");
    for range in [0..65_536, 131_072..300_000] {
        volume.read(range).await.expect("the other blocks are whole");
    }
    for range in [65_535..65_537, 131_071..131_072] {
        let error = volume.read(range).await.expect_err("it is damaged");
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
    }
}

#[compio::test]
async fn test_only_what_can_be_read_is_opened() {
    let (_dir, shelf) = shelf().await;
    let id = parity(&shelf, b"parity", 6).await;
    let error = shelf.volume_open(id).await.expect_err("it has no chunks");
    assert!(error.to_string().ends_with("it has parity, and no chunks"), "{error}");
    let volume = shelf.volume_create().await.expect("creates it");
    let error = shelf.volume_open_raw(volume.id()).await.expect_err("it is still written to");
    assert!(matches!(error, Error::NotClosed { .. }), "{error}");
    let error = shelf.volume_open_raw(VolumeId::new(99)).await.expect_err("it isn't there");
    assert!(matches!(error, Error::NoVolume { .. }), "{error}");
}

#[compio::test]
async fn test_parity_without_its_footer_is_not_opened() {
    let (dir, shelf) = shelf().await;
    let id = parity(&shelf, &data(100_000), 4096).await;
    let path = dir.path().join(format!("volumes/{id}.vol"));
    let mut file = fs::read(&path).expect("reads it");
    // Nobody writes to it any more, whatever it looks like
    drop(shelf);
    let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("opens it again");
    let last = file.len() - 1;
    file[last] ^= 1;
    fs::write(&path, &file).expect("writes it");
    let error = shelf.volume_open_raw(id).await.expect_err("nobody knows what it has");
    assert!(matches!(error, Error::Damaged { .. }), "{error}");
    // Nor if it is also unknown what it was
    file[0] ^= 1;
    fs::write(&path, &file).expect("writes it");
    assert!(shelf.volume_open_raw(id).await.is_err());
}
