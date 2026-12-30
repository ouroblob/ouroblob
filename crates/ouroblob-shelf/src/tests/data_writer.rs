use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::Context;
use std::task::Waker;
use std::time::Duration;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;
use crate::shelf::Shelf;
use crate::shelf::ShelfOptions;

const OPTIONS: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

/// A shelf on a real disk, as only that has no page cache in between.
async fn shelf() -> (tempfile::TempDir, Shelf) {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).expect("a temporary directory");
    let shelf = Shelf::open(dir.path(), OPTIONS).await.expect("creates it");
    (dir, shelf)
}

fn data(len: usize) -> Bytes {
    (0..len).map(|at| (at * 7 + len) as u8).collect()
}

async fn write(writer: &mut DataWriter, len: usize) -> Offset {
    let data = data(len);
    let crc = crc32c::crc32c(&data);
    writer.write(format!("owner of {len}").into(), data, crc).await.expect("writes it")
}

fn names(dir: &Path) -> Vec<String> {
    let entries = fs::read_dir(dir.join("volumes")).expect("lists it");
    entries.map(|entry| entry.expect("is there").file_name().into_string().expect("is text")).collect()
}

/// Waits until a dropped writer has removed its file.
async fn wait_until_empty(dir: &Path) {
    while !names(dir).is_empty() {
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[compio::test]
async fn test_a_volume_is_like_any_other_once_it_is_closed() {
    let (dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    let id = writer.id();
    let lens = [0, 1, 4000, 70_000, 900_000, 8 << 20, 3, 5 << 20, 65_536, 17];
    let mut chunks = Vec::new();
    for len in lens {
        chunks.push((write(&mut writer, len).await, len));
    }
    assert!(shelf.volume_list().await.expect("lists them").is_empty());
    assert_eq!(shelf.load().writing, 1);
    let len = writer.close().await.expect("closes it");
    assert_eq!(names(dir.path()), [format!("{id}.vol")]);
    assert_eq!(shelf.load().writing, 0);
    let info = shelf.volume_list().await.expect("lists them")[0];
    assert_eq!((info.id, info.len, info.closed), (id, len, true));

    let volume = shelf.volume_open(id).await.expect("opens it");
    let mut found = volume.chunks_with_data().await;
    for (offset, len) in chunks {
        assert_eq!(volume.read(offset).await.expect("reads it"), data(len));
        let chunk = found.next().await.expect("there are more").expect("it is whole");
        assert_eq!((chunk.offset, chunk.data), (offset, Some(data(len))));
        assert_eq!(chunk.owner, format!("owner of {len}"));
    }
    assert!(found.next().await.is_none());
    // The next volume gets another id
    assert!(shelf.volume_create().await.expect("creates it").id() > id);
}

#[compio::test]
async fn test_after_a_damaged_header_the_next_batch_is_found() {
    let (dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    let mut offsets = Vec::new();
    for _ in 0..5 {
        offsets.push(write(&mut writer, 400_000).await);
    }
    let id = writer.id();
    writer.close().await.expect("closes it");
    let path = dir.path().join(format!("volumes/{id}.vol"));
    let mut content = fs::read(&path).expect("reads it");
    content[offsets[1].position as usize + 10] ^= 1;
    fs::write(&path, content).expect("writes it");
    let volume = shelf.volume_open(id).await.expect("opens it");
    let mut chunks = volume.chunks().await;
    let mut found = Vec::new();
    while let Some(chunk) = chunks.next().await {
        found.push(chunk.ok().map(|chunk| chunk.offset));
    }
    assert_eq!(found, [Some(offsets[0]), None, Some(offsets[3]), Some(offsets[4])]);
}

#[compio::test]
async fn test_a_dropped_volume_leaves_nothing() {
    let (dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    write(&mut writer, 6 << 20).await;
    assert_eq!(names(dir.path()).len(), 1);
    drop(writer);
    wait_until_empty(dir.path()).await;
}

#[compio::test]
async fn test_a_wrong_chunk_is_left_out_and_a_dropped_write_breaks_the_volume() {
    let (_dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    let wrong = writer.write(Bytes::new(), data(10), 1).await;
    assert!(matches!(wrong, Err(Error::InvalidArgument { .. })));
    write(&mut writer, 10).await;

    let large = data(8 << 20);
    let crc = crc32c::crc32c(&large);
    // It has to wait for the disk, as it is larger than all that is written at once
    let polled = pin!(writer.write(Bytes::new(), large, crc)).poll(&mut Context::from_waker(Waker::noop()));
    assert!(polled.is_pending());
    let error = writer.write(Bytes::new(), Bytes::new(), 0).await.expect_err("it is broken");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    let error = writer.close().await.expect_err("it is broken");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
}
