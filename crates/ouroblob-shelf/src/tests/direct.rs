use std::fs;
use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::task::Context;
use std::task::Waker;
use std::time::Duration;

use ::bytes::Bytes;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;
use crate::format::VolumeKind;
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
        let id = parity(&shelf, &bytes(len), piece).await;
        check(&shelf.volume_open_raw(id).await.expect("opens it"), &bytes(len)).await;
    }
}

#[compio::test]
async fn test_a_volume_with_chunks_is_read_as_its_file_is() {
    let (dir, shelf) = shelf().await;
    let mut writer = shelf.volume_reserve().data_writer().await.expect("starts one");
    let chunk = Bytes::from(bytes(200_000));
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
    let id = parity(&shelf, &bytes(300_000), 300_000).await;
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
    let id = parity(&shelf, &bytes(100_000), 4096).await;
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

#[compio::test]
async fn test_chunks_are_checked_by_their_headers() {
    let (dir, shelf) = shelf().await;
    let volume = shelf.volume_create().await.expect("creates it");
    let mut chunks = Vec::new();
    for len in [0, 100, 70_000, 5] {
        let data = Bytes::from(bytes(len));
        let crc = crc32c::crc32c(&data);
        chunks.push((volume.write("owner".into(), data, crc).await.expect("writes it").position, crc));
    }
    let id = volume.id();
    volume.close().await.expect("closes it");
    let path = dir.path().join(format!("volumes/{id}.vol"));
    let mut file = fs::read(&path).expect("reads it");
    // The data of one, and the header of another one
    file[chunks[2].0 as usize + 1000] ^= 1;
    file[chunks[3].0 as usize + 20] ^= 1;
    fs::write(&path, &file).expect("writes it");

    let raw = shelf.volume_open_raw(id).await.expect("opens it");
    for (position, crc) in &chunks[..3] {
        raw.check_header(*position, *crc).await.expect("it is as it was");
    }
    let error = raw.check_header(chunks[1].0, 7).await.expect_err("it is another one");
    assert!(matches!(error, Error::OtherChunk { .. }), "{error}");
    let error = raw.check_header(chunks[3].0, chunks[3].1).await.expect_err("it is damaged");
    assert!(matches!(error, Error::Damaged { .. }), "{error}");
    for position in [0, 1, chunks[1].0 + 8, file.len() as u64, u64::MAX] {
        let error = raw.check_header(position, 7).await.expect_err("nothing starts there");
        assert!(matches!(error, Error::NoChunk { .. }), "{position}: {error}");
    }

    let id = parity(&shelf, &bytes(100_000), 4096).await;
    let error = shelf.volume_open_raw(id).await.expect("opens it").check_header(4096, 7).await;
    assert!(matches!(error, Err(Error::Damaged { .. })), "{error:?}");
}

#[test]
fn test_a_buffer_starts_at_a_page_and_has_room() {
    for len in [1, 4096, 100_000, 1 << 20] {
        let buf = buffer(len);
        assert_eq!(buf.len(), start_of(&buf));
        assert!(buf.as_ptr().addr().wrapping_add(buf.len()).is_multiple_of(PAGE));
        assert!(buf.capacity() - buf.len() >= len);
    }
}

#[compio::test]
async fn test_a_file_opens_also_if_its_file_system_has_only_the_cache() {
    // Linux doesn't open these past the cache
    let dir = Directory::open("/proc/self").await.expect("it is there");
    let file = open(&dir, "status", OpenOptions::new().read(true)).await.expect("opens it");
    assert!(file.metadata().await.expect("has some").is_file());
    let missing = open(&dir, "missing", OpenOptions::new().read(true)).await.expect_err("it isn't there");
    assert!(missing.is_not_found());
}

fn bytes(len: usize) -> Vec<u8> {
    (0..len).map(|at| (at * 7 + at / 251) as u8).collect()
}

#[compio::test]
async fn test_a_volume_without_a_file_has_the_same_bytes() {
    let (shelf, uuid, id) = (ShelfId::new(3), Uuid::from_u128(7), VolumeId::new(5));
    let (mut builder, header) = VolumeBuilder::new(shelf, uuid, id);
    let (mut content, mut chunks) = (header.to_vec(), Vec::new());
    for size in [0, 1, 100_000, 1 << 20, 3, 65_536] {
        let (owner, data) = (Bytes::from(vec![b'o'; size % 10]), Bytes::from(bytes(size)));
        let crc = crc32c::crc32c(&data);
        assert!(builder.chunk(owner.clone(), data.clone(), crc ^ 1).is_err());
        let (offset, bytes) = builder.chunk(owner.clone(), data.clone(), crc).expect("adds it");
        bytes.iter().for_each(|bytes| content.extend_from_slice(bytes));
        chunks.push((offset, owner, data));
    }
    let (end, length) = builder.finish();
    end.iter().for_each(|bytes| content.extend_from_slice(bytes));
    assert_eq!(length, content.len() as u64);

    let mut parser = crate::VolumeParser::new(shelf, id, length);
    parser.push(&content);
    for (offset, owner, data) in chunks {
        let chunk = parser.next_chunk().expect("it is right").expect("it is there");
        assert_eq!((chunk.offset, chunk.owner, chunk.data), (offset, owner, Some(data)));
    }
    assert_eq!(parser.next_chunk().expect("it is right"), None);
    assert!(parser.is_done());
}
