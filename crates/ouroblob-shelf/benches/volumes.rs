//! Measures how fast a volume of 256 MiB is written and read, through the page cache of
//! the system and past it: `cargo bench -p ouroblob-shelf`. It needs a file system
//! that can do without the cache where the target directory is.

#![allow(clippy::disallowed_methods, reason = "a benchmark may block its thread")]

fn main() {
    #[cfg(not(compio_sim))]
    volumes::run();
}

#[cfg(not(compio_sim))]
mod volumes {
    use std::time::Instant;

    use bytes::Bytes;
    use compio::runtime::Runtime;
    use futures_util::StreamExt;
    use futures_util::stream;
    use ouroblob_shelf::Shelf;
    use ouroblob_shelf::ShelfOptions;
    use ouroblob_types::Disk;
    use ouroblob_types::ShelfId;
    use ouroblob_types::Uuid;
    use ouroblob_types::VolumeId;
    use rustix::fs::Advice;

    const MIB: usize = 1 << 20;
    const CHUNKS: usize = 256;
    const ROUNDS: usize = 5;

    pub(crate) fn run() {
        Runtime::new().expect("starts").block_on(measure());
    }

    async fn measure() {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
        let options =
            ShelfOptions { id: ShelfId::new(1), uuid: Uuid::from_u128(7), disk: Disk::Ssd, create: true };
        let shelf = Shelf::open(dir.path(), options).await.expect("creates it");
        let mut rng = 1_u64;
        let data: Bytes = (0..MIB)
            .map(|_| {
                rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                (rng >> 56) as u8
            })
            .collect();
        println!("a volume of 256 MiB with chunks of 1 MiB, on one thread, in MiB/s:");
        for _ in 0..ROUNDS {
            let start = Instant::now();
            let cached = write_cached(&shelf, &data).await;
            report("write through the cache, and sync", start);
            let start = Instant::now();
            let direct = write_direct(&shelf, &data).await;
            report("write past the cache", start);
            let path = dir.path().join(format!("volumes/{cached}.vol"));
            let file = std::fs::File::open(path).expect("opens it");
            rustix::fs::fadvise(&file, 0, None, Advice::DontNeed).expect("empties the cache");
            for what in ["read through an empty cache, and check", "read from the cache, and check"] {
                let start = Instant::now();
                read_cached(&shelf, cached).await;
                report(what, start);
            }
            let start = Instant::now();
            read_direct(&shelf, direct).await;
            report("read past the cache", start);
            for id in [cached, direct] {
                shelf.volume_delete(id).await.expect("deletes it");
            }
        }
    }

    fn report(what: &str, start: Instant) {
        println!("{what:40} {:6.0}", CHUNKS as f64 / start.elapsed().as_secs_f64());
    }

    async fn write_cached(shelf: &Shelf, data: &Bytes) -> VolumeId {
        let volume = shelf.volume_create().await.expect("creates it");
        for _ in 0..CHUNKS {
            volume.write(Bytes::new(), data.clone(), crc32c::crc32c(data)).await.expect("writes it");
        }
        let id = volume.id();
        volume.close().await.expect("closes it");
        id
    }

    async fn write_direct(shelf: &Shelf, data: &Bytes) -> VolumeId {
        let mut writer = shelf.volume_reserve().data_writer().await.expect("starts it");
        for _ in 0..CHUNKS {
            writer.write(Bytes::new(), data.clone(), crc32c::crc32c(data)).await.expect("writes it");
        }
        let id = writer.id();
        writer.close().await.expect("closes it");
        id
    }

    async fn read_cached(shelf: &Shelf, id: VolumeId) {
        let volume = shelf.volume_open(id).await.expect("opens it");
        let mut chunks = volume.chunks_with_data().await;
        while let Some(chunk) = chunks.next().await {
            chunk.expect("it is whole");
        }
    }

    /// Reads it like the service for other nodes: in pieces, four at a time.
    async fn read_direct(shelf: &Shelf, id: VolumeId) {
        let volume = shelf.volume_open_raw(id).await.expect("opens it");
        let pieces = (0..volume.len()).step_by(MIB);
        let reads = stream::iter(pieces).map(|at| volume.read(at..at + MIB as u64)).buffered(4);
        reads.for_each(async |piece| drop(piece.expect("reads it"))).await;
    }
}
