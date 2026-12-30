use std::path::PathBuf;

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
        let volume = Volume::open(self.path(), SHELF.id, SHELF.uuid, self.id);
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
