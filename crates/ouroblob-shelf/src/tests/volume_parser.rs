use std::fs;

use bytes::Bytes;
use ouroblob_types::Disk;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;

const SHELF: ShelfId = ShelfId::new(3);

/// The bytes of a volume with chunks of these sizes, and what they are.
async fn volume(sizes: &[usize]) -> (Vec<u8>, Vec<Chunk>) {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let options = ShelfOptions { id: SHELF, uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
    let shelf = Shelf::open(temp.path(), options).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates one");
    let id = volume.id();
    for (index, size) in sizes.iter().enumerate() {
        let data = Bytes::from(vec![index as u8 + 1; *size]);
        let owner = Bytes::from(vec![b'o'; index % 10]);
        let crc = crc32c::crc32c(&data);
        volume.write(owner, data, crc).await.expect("writes it");
        if index % 3 == 0 {
            volume.sync().await.expect("ends the batch");
        }
    }
    volume.close().await.expect("closes it");
    let reader = shelf.volume_open(id).await.expect("opens it");
    let mut found = reader.chunks_with_data().await;
    let mut chunks = Vec::new();
    while let Some(chunk) = found.next().await {
        chunks.push(chunk.expect("it is as it was written"));
    }
    (fs::read(temp.path().join("volumes/1.vol")).expect("reads it"), chunks)
}

/// Finds the chunks in bytes that come in pieces.
fn parse(bytes: &[u8], piece: usize, len: usize) -> Result<(Vec<Chunk>, bool), Error> {
    let mut parser = VolumeParser::new(SHELF, VolumeId::new(1), len as u64);
    let mut chunks = Vec::new();
    for piece in bytes.chunks(piece) {
        parser.push(piece);
        while let Some(chunk) = parser.next_chunk()? {
            chunks.push(chunk);
        }
    }
    Ok((chunks, parser.is_done()))
}

const SIZES: [usize; 9] = [0, 1, 4000, 100_000, 3950, 1 << 20, 65_536, 3, 3960];

#[compio::test]
async fn test_all_chunks_are_found_whatever_the_pieces() {
    for sizes in [&[][..], &SIZES] {
        let (bytes, expected) = volume(sizes).await;
        assert_eq!(expected.len(), sizes.len());
        for piece in [1000, 4096, 4097, 300_000, bytes.len()] {
            let (chunks, is_done) = parse(&bytes, piece, bytes.len()).expect("it is as it was written");
            assert!(chunks == expected && is_done, "in pieces of {piece}");
        }
    }
}

#[compio::test]
async fn test_a_volume_that_is_cut_off_is_not_done() {
    let (bytes, _) = volume(&SIZES).await;
    for left in [0, 4000, 4096, 200_000, bytes.len() - 1] {
        let found = parse(&bytes[..left], 4096, bytes.len());
        assert!(!found.expect("nothing is wrong yet").1, "{left}");
    }
    for len in [0, 4096, bytes.len() - 4096] {
        assert!(parse(&bytes, 4096, len).is_err(), "the footer is not where {len} bytes would end");
    }
}

#[compio::test]
async fn test_no_damage_is_overlooked() {
    let (bytes, expected) = volume(&SIZES).await;
    // Some of the padding of a chunk isn't checked, as it has nothing to say
    let mut overlooked = 0;
    for at in (0..bytes.len()).step_by(997) {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        if let Ok((chunks, is_done)) = parse(&damaged, 1 << 20, bytes.len()) {
            assert!(chunks == expected && is_done, "{at}");
            overlooked += 1;
        }
    }
    assert!(overlooked < 5, "{overlooked}");
}

#[compio::test]
async fn test_a_single_chunk_is_found_in_its_bytes() {
    let (bytes, expected) = volume(&SIZES).await;
    for chunk in expected {
        let start = chunk.offset.position as usize;
        let end = bytes.len().min(start + Chunk::max_size(chunk.len) as usize);
        let own = Bytes::copy_from_slice(&bytes[start..end]);
        assert_eq!(Chunk::parse(chunk.offset, &own).expect("it is as it was written"), chunk);
        let elsewhere = Offset { position: chunk.offset.position + 8, ..chunk.offset };
        assert!(Chunk::parse(elsewhere, &own).is_err());
        for cut in [0, 10, 63, 63 + chunk.len as usize] {
            assert!(Chunk::parse(chunk.offset, &Bytes::slice(&own, ..cut)).is_err(), "{cut}");
        }
    }
}

#[compio::test]
async fn test_it_goes_on_with_the_batch_after_a_damaged_one() {
    let (mut bytes, expected) = volume(&SIZES).await;
    let starts: Vec<_> = (0..bytes.len() / 4096)
        .map(|page| page * 4096)
        .filter(|at| {
            let parser = VolumeParser::new(SHELF, VolumeId::new(1), bytes.len() as u64);
            parser.is_batch(*at as u64, &bytes[*at..at + 4096])
        })
        .collect();
    // Each write that is waited for is one
    assert_eq!(starts.len(), SIZES.len());
    let damaged = expected[2].offset.position as usize;
    bytes[damaged] ^= 1;
    let mut parser = VolumeParser::new(SHELF, VolumeId::new(1), bytes.len() as u64);
    parser.push(&bytes);
    let mut found = Vec::new();
    let error = loop {
        match parser.next_chunk() {
            Ok(chunk) => found.extend(chunk),
            Err(error) => break error,
        }
    };
    assert!(matches!(error, Error::Damaged { offset, .. } if offset == expected[2].offset), "{error}");
    assert_eq!(parser.after(), None, "its header is damaged");
    let next = *starts.iter().find(|start| **start > damaged).expect("there is one");
    assert_eq!(parser.position(), damaged as u64);
    parser.resume_at(next as u64);
    parser.push(&bytes[next..]);
    while let Some(chunk) = parser.next_chunk().expect("the rest is fine") {
        found.push(chunk);
    }
    assert!(parser.is_done());
    // If only its data is damaged, it is known where the next one starts
    bytes[damaged] ^= 1;
    bytes[damaged + 100] ^= 1;
    parser.resume_at(damaged as u64);
    parser.push(&bytes[damaged..]);
    assert!(parser.next_chunk().is_err());
    assert!(parser.after().is_some_and(|after| after.next_multiple_of(4096) == next as u64));

    let left =
        expected.into_iter().filter(|chunk| !(damaged..next).contains(&(chunk.offset.position as usize)));
    assert_eq!(found, left.collect::<Vec<_>>());
}

#[compio::test]
async fn test_what_a_newer_version_has_written_is_not_damaged() {
    let (bytes, expected) = volume(&[10, 20]).await;
    // A flag of the first chunk, and the version of the volume
    for (start, len, at) in [(PAGE, HEADER, 4), (0, PAGE, 8)] {
        let mut newer = bytes.clone();
        newer[start + at] |= 4;
        crate::format::seal(&mut newer[start..start + len]);
        let error = parse(&newer, bytes.len(), bytes.len()).expect_err("nobody knows it");
        assert!(matches!(error, Error::Newer { .. }), "{error}");
    }
    let mut newer = bytes[PAGE..].to_vec();
    newer[4] |= 4;
    crate::format::seal(&mut newer[..HEADER]);
    let error = Chunk::parse(expected[0].offset, &newer.into()).expect_err("nobody knows it");
    assert!(matches!(error, Error::Newer { .. }), "{error}");
}
