use std::fs;
use std::path::PathBuf;

use compio::fs::File;
use futures_util::future::join_all;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;
use crate::Volume;

const SHELF: ShelfOptions =
    ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };

/// A volume on a shelf of its own, and the chunks that were written to it.
struct Fixture {
    dir: tempfile::TempDir,
    id: VolumeId,
    chunks: Vec<Chunk>,
}

impl Fixture {
    /// Writes a batch for each list of lengths. Its writer goes away without closing
    /// it, as after a crash, unless it is to be `closed`.
    async fn new(batches: &[&[usize]], closed: bool) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let shelf = Shelf::open(dir.path(), SHELF).await.expect("creates it");
        let writer = shelf.volume_create().await.expect("creates it");
        let mut chunks = Vec::new();
        for batch in batches {
            let writes = batch.iter().enumerate().map(async |(index, len)| {
                let data: Bytes = (0..*len).map(|at| (at % 251 + index) as u8).collect();
                let owner = Bytes::from(format!("owner of {len}"));
                let crc = crc32c::crc32c(&data);
                let offset = writer.write(owner.clone(), data.clone(), crc).await.expect("writes it");
                Chunk { offset, owner, written_ms: 0, len: *len as u64, crc, data: Some(data) }
            });
            chunks.extend(join_all(writes).await);
        }
        let id = writer.id();
        if closed {
            writer.close().await.expect("closes it");
        }
        Self { dir, id, chunks }
    }

    fn path(&self) -> PathBuf {
        self.dir.path().join("volumes/1.vol")
    }

    /// Goes through the volume, which is opened anew. Returns the indexes of the chunks,
    /// and the positions of what is damaged.
    async fn walk(&self, with_data: bool) -> Vec<Result<usize, u64>> {
        let file = File::open(self.path()).await.expect("is there");
        let volume = Volume::open(file, self.path(), SHELF.id, SHELF.uuid, self.id);
        let volume = volume.await.expect("opens it");
        let mut chunks = if with_data { volume.chunks_with_data().await } else { volume.chunks().await };
        let mut found = Vec::new();
        while let Some(next) = chunks.next().await {
            found.push(match next {
                Ok(chunk) => {
                    let index = self.chunks.iter().position(|written| written.offset == chunk.offset);
                    let index = index.expect("was written");
                    assert!(chunk.written_ms > 0);
                    let data = self.chunks[index].data.clone().filter(|_| with_data);
                    assert_eq!(
                        chunk,
                        Chunk { written_ms: chunk.written_ms, data, ..self.chunks[index].clone() }
                    );
                    Ok(index)
                }
                Err(Error::Damaged { offset, .. }) => Err(offset.position),
                Err(error) => panic!("{error}"),
            });
        }
        found
    }
}

#[compio::test]
async fn test_all_chunks_come_in_order() {
    let small = vec![100; 5000];
    let batches: [&[usize]; 5] =
        [&[0, 1, 5000], &small, &[WINDOW - 1, WINDOW, 2 * WINDOW + 1], &[8 * WINDOW, 3], &[7]];
    for closed in [true, false] {
        let fixture = Fixture::new(&batches, closed).await;
        let all: Vec<_> = (0..fixture.chunks.len()).map(Ok).collect();
        assert_eq!(fixture.walk(true).await, all);
        assert_eq!(fixture.walk(false).await, all);
    }
}

#[compio::test]
async fn test_an_empty_volume_has_no_chunks() {
    for closed in [true, false] {
        assert_eq!(Fixture::new(&[], closed).await.walk(true).await, []);
    }
}

#[compio::test]
async fn test_a_volume_that_is_written_ends_where_it_is_now() {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let shelf = Shelf::open(dir.path(), SHELF).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates it");
    for count in 1..=3 {
        volume.write(Bytes::new(), Bytes::new(), 0).await.expect("writes it");
        let mut chunks = volume.chunks().await;
        for _ in 0..count {
            chunks.next().await.expect("is there").expect("is fine");
        }
        assert!(chunks.next().await.is_none());
    }
}

/// Three batches of three chunks, on two pages each.
const BATCHES: [&[usize]; 3] = [&[1000, 5000, 100]; 3];

#[compio::test]
async fn test_only_what_is_damaged_is_missing() {
    let fixture = Fixture::new(&BATCHES, true).await;
    let at = fixture.chunks[4].offset.position;
    let owner = (chunk::data_start(5000) + 5000) as u64;
    let bytes = fs::read(fixture.path()).expect("reads it");
    // Where it is damaged, and what is found without the data and with it
    let after_header = [Ok(0), Ok(1), Ok(2), Ok(3), Err(at), Ok(6), Ok(7), Ok(8)];
    let only_it = [Ok(0), Ok(1), Ok(2), Ok(3), Err(at), Ok(5), Ok(6), Ok(7), Ok(8)];
    let nothing: Vec<_> = (0..9).map(Ok).collect();
    let cases: [(u64, &[_], &[_]); 5] = [
        (0, &after_header, &after_header),
        (HEADER as u64 - 1, &after_header, &after_header),
        (HEADER as u64, &nothing, &only_it),
        (owner - 1, &nothing, &only_it),
        (owner, &only_it, &only_it),
    ];
    for (place, without, with) in cases {
        let mut damaged = bytes.clone();
        damaged[(at + place) as usize] ^= 1;
        fs::write(fixture.path(), damaged).expect("damages it");
        assert_eq!(fixture.walk(false).await, without, "{place}");
        assert_eq!(fixture.walk(true).await, with, "{place}");
    }
}

#[compio::test]
async fn test_chunks_that_became_zeros_are_missed() {
    let fixture = Fixture::new(&BATCHES, true).await;
    let bytes = fs::read(fixture.path()).expect("reads it");
    let position = |index: usize| fixture.chunks[index].offset.position;
    let last = position(8) + chunk::chunk_size(100, fixture.chunks[8].owner.len()) as u64;
    // From a chunk on to the end of its batch: the last one, or all of them
    for (first, end, batch) in [(5, 6, 1), (8, 9, 2), (0, 3, 0), (3, 6, 1), (6, 9, 2)] {
        let from = position(first) as usize;
        let to = if batch == 2 { bytes.len() - PAGE } else { position(3 * batch + 3) as usize };
        let mut damaged = bytes.clone();
        damaged[from..to].fill(0);
        fs::write(fixture.path(), damaged).expect("damages it");
        let mut expected: Vec<_> = (0..first).map(Ok).collect();
        // An empty rest of a page is noticed only at the end
        let noticed = first % 3 == 0 || batch == 2;
        expected.extend(noticed.then_some(Err(from as u64)));
        expected.extend((end..9).map(Ok));
        expected.extend((!noticed).then_some(Err(last)));
        assert_eq!(fixture.walk(true).await, expected, "{first}..{end}");
    }
}

#[compio::test]
async fn test_a_volume_without_a_footer_may_end_anywhere() {
    let fixture = Fixture::new(&BATCHES, false).await;
    let bytes = fs::read(fixture.path()).expect("reads it");
    let ends: Vec<_> = fixture
        .chunks
        .iter()
        .map(|chunk| {
            let len = chunk.len as usize;
            chunk.offset.position as usize + chunk::chunk_size(len, chunk.owner.len())
        })
        .collect();
    for len in (PAGE..=bytes.len()).step_by(61) {
        fs::write(fixture.path(), &bytes[..len]).expect("cuts it");
        let whole = ends.iter().filter(|end| **end <= len).count();
        let mut found = fixture.walk(true).await;
        if found.last().is_some_and(Result::is_err) {
            found.pop();
        }
        assert_eq!(found, (0..whole).map(Ok).collect::<Vec<_>>(), "{len} bytes");
    }
}

/// The data of a chunk may be anything, also a volume.
#[compio::test]
async fn test_no_chunk_is_found_in_the_data_of_another() {
    let fixture = Fixture::new(&BATCHES, true).await;
    let shelf = Shelf::open(fixture.dir.path(), SHELF).await.expect("opens it");
    let volume = shelf.volume_create().await.expect("creates it");
    let bytes = fs::read(fixture.path()).expect("reads it");
    let start = chunk::data_start(bytes.len() + PAGE);
    // At the start of a page of the new volume, as they were in the old one
    let data = Bytes::from([vec![0; PAGE - start], bytes].concat());
    let offset = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await.expect("writes it");
    let id = volume.id();
    volume.close().await.expect("closes it");
    let path = fixture.dir.path().join("volumes/2.vol");
    let mut bytes = fs::read(&path).expect("reads it");
    bytes[offset.position as usize] ^= 1;
    fs::write(&path, bytes).expect("damages it");
    let volume = shelf.volume_open(id).await.expect("opens it");
    let mut chunks = volume.chunks().await;
    assert!(matches!(chunks.next().await, Some(Err(Error::Damaged { .. }))));
    assert!(chunks.next().await.is_none());
}
