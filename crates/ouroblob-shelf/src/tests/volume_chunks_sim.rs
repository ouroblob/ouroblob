use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use futures_util::future::join_all;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;
use crate::Volume;

/// Creates a volume of batches that have 100 chunks each.
async fn volume(batches: usize) -> (Volume, Vec<Offset>) {
    let options =
        ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
    let shelf = Shelf::open("/shelf", options).await.expect("creates it");
    let volume = shelf.volume_create().await.expect("creates it");
    let data = Bytes::from(vec![7; 1000]);
    let mut offsets = Vec::new();
    for _ in 0..batches {
        let write = || volume.write(Bytes::from_static(b"owner"), data.clone(), crc32c::crc32c(&data));
        let batch = join_all((0..100).map(|_| write())).await;
        offsets.extend(batch.into_iter().map(|offset| offset.expect("writes it")));
    }
    let id = volume.id();
    volume.close().await.expect("closes it");
    (shelf.volume_open(id).await.expect("opens it"), offsets)
}

async fn walk(mut chunks: Chunks<'_>) -> Vec<Result<Offset, Error>> {
    let mut found = Vec::new();
    while let Some(next) = chunks.next().await {
        found.push(next.map(|chunk| chunk.offset));
    }
    found
}

#[compio_sim::test]
async fn test_many_small_chunks_need_few_reads() {
    let (volume, offsets) = volume(50).await;
    let (disk, reads) = (compio_sim::fs::Disk::current(), OpFilter::any().kinds([DiskOp::Read]));
    for with_data in [false, true] {
        let before = disk.ops(&reads);
        let chunks = if with_data { volume.chunks_with_data().await } else { volume.chunks().await };
        assert_eq!(walk(chunks).await.len(), offsets.len());
        let count = disk.ops(&reads) - before;
        // The footer, and what may be left at the end
        assert!(count <= volume.len() / WINDOW as u64 + 2, "{count} reads");
    }
}

#[compio_sim::test]
async fn test_a_page_that_cannot_be_read_costs_only_its_chunks() {
    let (volume, offsets) = volume(3).await;
    let disk = compio_sim::fs::Disk::current();
    // In the data of a chunk, and in a header
    let (data, header) = (offsets[10].position + 500, offsets[150].position + 10);
    for position in [data, header] {
        disk.latent_error("/shelf/volumes/1.vol", position, 1).expect("it is there");
    }
    let found = walk(volume.chunks_with_data().await).await;
    assert!(found.iter().flatten().is_sorted());
    let is_found = |offset: &&Offset| found.iter().flatten().any(|found| found == *offset);
    let lost: Vec<_> = offsets.iter().filter(|offset| !is_found(offset)).collect();
    // The rest of the second batch, too
    let expected: Vec<_> = offsets[10..11].iter().chain(&offsets[150..200]).collect();
    assert_eq!(lost, expected);
    let errors: Vec<_> = found.iter().filter_map(|found| found.as_ref().err()).collect();
    assert!(matches!(errors[..], [Error::Io { .. }, Error::Io { .. }]), "{errors:?}");
}
