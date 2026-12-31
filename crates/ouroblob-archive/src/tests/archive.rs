use std::net::Ipv4Addr;

use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_test_bucket::Fault;
use ouroblob_test_bucket::TestBucket;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::crc32c;

use super::*;
use crate::BucketOptions;

const UUID: Uuid = Uuid::from_u128(7);
const LENGTHS: [usize; 5] = [0, 100, 65_536, 1 << 20, 8 << 20];

/// An archive with one volume, and the chunks in it.
async fn start() -> (TestBucket, Archive, Vec<(Offset, Bytes)>) {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let options = ShelfOptions { id: ShelfId::new(3), uuid: UUID, disk: Disk::Ssd, create: true };
    let shelf = Shelf::open(temp.path(), options).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates one");
    let (id, mut chunks) = (volume.id(), Vec::new());
    for length in LENGTHS {
        let data: Bytes = (0..length).map(|at| (at / 3 + at / 1000) as u8).collect();
        let offset = volume.write("owner".into(), data.clone(), crc32c(&data)).await.expect("writes it");
        chunks.push((offset, data));
    }
    volume.close().await.expect("closes it");
    let bytes = compio::fs::read(temp.path().join("volumes/1.vol")).await.expect("reads it");

    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    let options = BucketOptions::new(format!("http://{}", server.address()), "bucket", "key", "secret");
    let bucket = Bucket::new(options).await.expect("they are right");
    let archive = Archive::new(bucket, "cold/", UUID);
    let name = "cold/00000000-0000-0000-0000-000000000007/00000000000000000001";
    assert_eq!(archive.volume_name(id), name);
    server.set(name, Some(bytes.into()));
    (server, archive, chunks)
}

#[compio::test]
async fn test_any_range_of_a_chunk_is_read() {
    let (server, archive, chunks) = start().await;
    for (offset, data) in chunks {
        let (length, crc) = (data.len() as u64, crc32c(&data));
        // It remembers what comes before the data
        let mut is_known = false;
        for (start, end) in
            [(0, length), (0, length / 9), (length / 2, length), (length - length / 9, length)]
        {
            let found = archive.chunk_read(offset, length, crc, start..end).await.expect("reads");
            assert!(found == data.slice(start as usize..end as usize), "{start}..{end} of {length}");
            let requests = server.take_asked().len();
            assert_eq!(requests, if start >= GAP && !is_known { 2 } else { 1 }, "{start}..{end} of {length}");
            is_known = true;
        }
    }
}

#[compio::test]
async fn test_only_what_was_written_is_returned() {
    let (server, archive, chunks) = start().await;
    let (offset, data) = chunks[3].clone();
    let (length, crc) = (data.len() as u64, crc32c(&data));
    let read = async |offset, length, crc| archive.chunk_read(offset, length, crc, 0..length).await;

    // Damage on the way is gone the next time
    let mut left = 1;
    server.fail(move |_| {
        left -= 1;
        if left >= 0 { Fault::Damage } else { Fault::None }
    });
    assert_eq!(read(offset, length, crc).await, Ok(data));
    server.fail(|_| Fault::Damage);
    assert!(matches!(read(offset, length, crc).await, Err(Error::Damaged(_))));
    server.fail(|_| Fault::None);

    // Another chunk, or none
    let elsewhere = |position| Offset { position, ..offset };
    for (offset, length, crc) in [
        (offset, length, crc ^ 1),
        (offset, length - 1, crc),
        (offset, u64::MAX, crc),
        (elsewhere(offset.position + 8), length, crc),
        (elsewhere(u64::MAX - 7), length, crc),
        (elsewhere(1 << 40), length, crc),
    ] {
        let error = read(offset, length, crc).await.expect_err("it isn't there");
        assert!(matches!(error, Error::Damaged(_)), "{offset} {error}");
    }
    let other = Offset { volume: VolumeId::new(2), ..offset };
    assert!(matches!(read(other, length, crc).await, Err(Error::NotFound(_))));
}

#[compio::test]
async fn test_a_part_of_a_chunk_has_the_crc_of_all_behind_it() {
    let (server, archive, chunks) = start().await;
    let (offset, data) = chunks[3].clone();
    let (length, crc) = (data.len() as u64, crc32c(&data));
    let name = archive.volume_name(offset.volume);
    let mut bytes = server.get(&name).expect("it is there").to_vec();
    // The first block, and its CRC after the header
    let (at, blocks) = (offset.position as usize, data.len().div_ceil(64 << 10));
    let block = at + 64 + 4 * blocks;
    bytes[block] ^= 1;
    let forged = crc32c(&bytes[block..block + (64 << 10)]);
    bytes[at + 64..at + 68].copy_from_slice(&forged.to_le_bytes());
    server.set(&name, Some(bytes.into()));
    assert!(archive.chunk_read(offset, length, crc, 0..length).await.is_err(), "all of it");
    let part = archive.chunk_read(offset, length, crc, 0..10).await;
    assert!(part.is_err(), "it returns {part:?}, but {:?} was written", &data[..10]);
}
