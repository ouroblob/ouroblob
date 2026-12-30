//! Files of a shelf that hold anything.

use std::fs;

use bytes::Bytes;
use bytes::BytesMut;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use ouroblob_types::Disk;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;
use tempfile::TempDir;

use crate::*;

const SHELF: ShelfId = ShelfId::new(3);
const SIZES: [usize; 6] = [0, 1, 3950, 70_000, 3, 3960];
/// What reading a volume may allocate: a few of the largest chunks.
const MOST_BYTES: usize = 64 << 20;
const FILES: [&str; 4] = ["shelf.meta", "index/volumes.list", "volumes/1.vol", "volumes/2.vol"];

async fn open(dir: &TempDir, create: bool) -> Result<Shelf, Error> {
    Shelf::open(dir.path(), ShelfOptions { id: SHELF, uuid: Uuid::from_u128(7), disk: Disk::Ssd, create })
        .await
}

/// Makes a shelf with two volumes, and returns the bytes of its files and where the chunks
/// of a volume are.
async fn shelf(dir: &TempDir) -> (Vec<Vec<u8>>, Vec<Offset>) {
    let shelf = open(dir, true).await.expect("creates it");
    let mut offsets = Vec::new();
    for _ in 0..2 {
        let volume = shelf.volume_create().await.expect("creates one");
        offsets.clear();
        for (index, size) in SIZES.into_iter().enumerate() {
            let data = Bytes::from(vec![index as u8 + 1; size]);
            let crc = crc32c::crc32c(&data);
            let owner = Bytes::from(vec![b'o'; index]);
            offsets.push(volume.write(owner, data, crc).await.expect("writes it"));
            if index % 3 == 1 {
                volume.sync().await.expect("ends the batch");
            }
        }
        volume.close().await.expect("closes it");
    }
    drop(shelf);
    (FILES.iter().map(|file| fs::read(dir.path().join(file)).expect("reads it")).collect(), offsets)
}

/// Damages a file, and often makes the CRC right again of what was hit.
fn damage(random: &mut Random, bytes: &mut Vec<u8>, starts: &[usize]) {
    let has_starts = !starts.is_empty();
    if has_starts && random.once_in(2) {
        // The header of a chunk, the first page or the last one
        let start = starts[random.below(starts.len())];
        let length = if start == 0 || start + 4096 == bytes.len() { 4096 } else { 64 };
        let at = start + random.below(64);
        let number = random.number().to_le_bytes();
        let width = [1, 2, 4, 8][random.below(4)].min(start + length - at);
        bytes[at..at + width].copy_from_slice(&number[..width]);
        seal(&mut bytes[start..start + length]);
    } else {
        random.damage(bytes);
        if !has_starts && bytes.len() >= 4 && random.once_in(2) {
            seal(bytes);
        }
    }
}

fn seal(bytes: &mut [u8]) {
    let end = bytes.len() - 4;
    let crc = crc32c::crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&crc.to_le_bytes());
}

/// Returns where a volume has something with a CRC of its own.
fn starts(bytes: &[u8], offsets: &[Offset]) -> Vec<usize> {
    let chunks = offsets.iter().map(|offset| offset.position as usize);
    [0, bytes.len() - 4096].into_iter().chain(chunks).collect()
}

#[compio::test]
async fn test_no_file_stops_who_opens_the_shelf() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (files, offsets) = shelf(&dir).await;
    run(MOST_BYTES, async |random: &mut Random| {
        let hit = random.below(FILES.len());
        for (index, (file, bytes)) in FILES.iter().zip(&files).enumerate() {
            let mut bytes = bytes.clone();
            if index == hit {
                let starts = if index > 1 { starts(&bytes, &offsets) } else { Vec::new() };
                damage(random, &mut bytes, &starts);
            }
            fs::write(dir.path().join(file), bytes).expect("writes it");
        }
        let directory = Directory::open(dir.path()).await.expect("opens it");
        let _ = Shelf::find(&directory).await;
        let Ok(shelf) = open(&dir, false).await else { return };
        let _ = shelf.volume_list().await;
        for id in [1, 2, 3].map(VolumeId::new) {
            let _ = shelf.volume_info(id).await;
            if let Ok(raw) = shelf.volume_open_raw(id).await {
                let start = random.number();
                let _ = raw.read(start..start.saturating_add(random.number().min(1 << 20))).await;
            }
            let Ok(volume) = shelf.volume_open(id).await else { continue };
            for with_data in [false, true] {
                let mut chunks =
                    if with_data { volume.chunks_with_data().await } else { volume.chunks().await };
                while let Some(chunk) = chunks.next().await {
                    let Ok(chunk) = chunk else { continue };
                    assert!(chunk.data.is_none_or(|data| data.len() as u64 == chunk.len));
                }
            }
            let position = if random.once_in(2) {
                offsets[random.below(offsets.len())].position
            } else {
                random.number()
            };
            let offset = Offset { shelf: SHELF, volume: id, position };
            let _ = volume.read(offset).await;
            let start = random.number();
            let _ = volume.read_range(offset, start..random.number()).await;
            let _ = volume.read_expected(offset, 7, Some(start..start.saturating_add(9))).await;
        }
    })
    .await;
}

#[compio::test]
async fn test_no_bytes_stop_who_parses_a_volume() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let (files, offsets) = shelf(&dir).await;
    let whole = &files[2];
    run(MOST_BYTES, async |random: &mut Random| {
        let mut bytes = whole.clone();
        damage(random, &mut bytes, &starts(whole, &offsets));
        let length = if random.once_in(4) { random.number() } else { bytes.len() as u64 };
        let mut parser = VolumeParser::new(SHELF, VolumeId::new(1), length);
        let (mut at, mut found) = (0, 0);
        // Whoever goes on after an error always gets further
        while at < bytes.len() {
            let end = bytes.len().min(at + 1 + random.below(100_000));
            parser.push(&bytes[at..end]);
            at = end;
            loop {
                match parser.next_chunk() {
                    Ok(Some(_)) => found += 1,
                    Ok(None) => break,
                    Err(_) => {
                        let next = parser.after().unwrap_or(parser.position() + 4096);
                        assert!(next > parser.position());
                        at = bytes.len().min(usize::try_from(next).unwrap_or(usize::MAX));
                        parser.resume_at(next);
                        break;
                    }
                }
            }
        }
        assert!(found <= SIZES.len());
        let offset = offsets[random.below(offsets.len())];
        let start = bytes.len().min(offset.position as usize);
        let _ = parser.is_batch(random.number(), &bytes[start..]);
        let _ = Chunk::parse(offset, &BytesMut::from(&bytes[start..]).freeze());
    })
    .await;
}
