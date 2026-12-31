use std::cell::RefCell;
use std::time::Duration;
use std::time::Instant;

use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::rand::below;
use futures_util::future::join_all;

use super::*;
use crate::Shelf;
use crate::ShelfOptions;
use crate::directory::Directory;
use crate::format::PAGE;
use crate::lock::Writing;

const SHELF: ShelfId = ShelfId::new(1);
const UUID: Uuid = Uuid::from_u128(7);
const ID: VolumeId = VolumeId::new(3);
const EIO: i32 = 5;

/// A chunk whose write returned.
#[derive(Clone)]
struct Written {
    offset: Offset,
    data: Bytes,
    synced: bool,
}

#[derive(Default)]
struct Log {
    chunks: RefCell<Vec<Written>>,
}

impl Log {
    /// Writes a chunk that no other one looks like.
    async fn write(&self, volume: &Volume, size: usize) -> Result<(), Error> {
        let data: Bytes = (0..size).map(|_| below(256) as u8).collect();
        let offset = volume.write(Bytes::from_static(b"owner"), data.clone(), crc32c::crc32c(&data)).await?;
        self.chunks.borrow_mut().push(Written { offset, data, synced: false });
        Ok(())
    }

    async fn write_synced(&self, volume: &Volume, size: usize) -> Result<(), Error> {
        let data: Bytes = (0..size).map(|_| below(256) as u8).collect();
        let written = volume.write_synced(Bytes::new(), data.clone(), crc32c::crc32c(&data));
        let offset = written.await?;
        self.chunks.borrow_mut().push(Written { offset, data, synced: true });
        Ok(())
    }

    async fn sync(&self, volume: &Volume) -> Result<(), Error> {
        let before = self.chunks.borrow().len();
        volume.sync().await?;
        self.synced(before);
        Ok(())
    }

    fn synced(&self, count: usize) {
        for chunk in &mut self.chunks.borrow_mut()[..count] {
            chunk.synced = true;
        }
    }

    /// Every chunk is there or gives an error, and `all` or the synced ones
    /// have to be there.
    async fn check(&self, volume: &Volume, all: bool) {
        let chunks = self.chunks.borrow().clone();
        for Written { offset, data, synced } in chunks {
            match volume.read(offset).await {
                Ok(read) => assert_eq!(read, data, "wrong data at {offset}"),
                Err(error) => assert!(!synced && !all, "lost: {error}"),
            }
            let end = data.len() as u64;
            match volume.read_range(offset, end / 2..end).await {
                Ok(read) => assert_eq!(read, data[data.len() / 2..], "wrong data at {offset}"),
                Err(error) => assert!(!synced && !all, "lost: {error}"),
            }
        }
        self.check_walk(volume, all).await;
    }

    /// Going through the volume finds the same chunks. There may be more, whose write
    /// did not return.
    async fn check_walk(&self, volume: &Volume, all: bool) {
        let mut written = self.chunks.borrow().clone();
        let mut chunks = volume.chunks_with_data().await;
        while let Some(next) = chunks.next().await {
            let Ok(chunk) = next else { continue };
            if let Some(index) = written.iter().position(|written| written.offset == chunk.offset) {
                assert_eq!(chunk.data, Some(written.swap_remove(index).data), "wrong data");
            }
        }
        assert!(written.iter().all(|chunk| !chunk.synced && !all), "a chunk isn't found");
    }
}

async fn create(path: &str) -> Result<Volume, Error> {
    let lock = Lock::take(&Directory::open("/").await?).await?;
    create_on(path, Arc::new(lock)).await
}

async fn create_on(path: &str, lock: Arc<Lock>) -> Result<Volume, Error> {
    let header = VolumeHeader { shelf: UUID, id: ID, created_ms: 1 };
    let dir = Directory::open("/").await?;
    let mut options = compio::fs::OpenOptions::new();
    let file = options.read(true).write(true).create_new(true).open(path).await.map_err(Error::io(path))?;
    let volume = Volume::create(file, path.into(), SHELF, header, lock, Health::default()).await?;
    dir.sync().await?;
    Ok(volume)
}

async fn open(path: &str) -> Result<Volume, Error> {
    let file = File::open(path).await.map_err(Error::io(path))?;
    Volume::open(file, path.into(), SHELF, UUID, ID).await
}

async fn inspect(path: &str) -> (u64, bool) {
    let file = File::open(path).await.expect("opens it");
    let (len, footer) = Volume::inspect(&file, UUID, ID).await.expect("inspects it");
    (len, footer.is_some())
}

/// Several tasks write and sync, and then the volume is closed.
async fn work(path: &str, log: &Rc<Log>) -> Result<(), Error> {
    let volume = Rc::new(create(path).await?);
    let tasks: Vec<_> = [100, 5000, 70_000]
        .into_iter()
        .map(|size| {
            let (volume, log) = (volume.clone(), log.clone());
            compio::runtime::spawn(async move {
                for round in 0..3 {
                    log.write(&volume, size + round).await?;
                    if round == 1 {
                        log.write_synced(&volume, 200).await?;
                    } else {
                        log.sync(&volume).await?;
                    }
                }
                Ok::<_, Error>(())
            })
        })
        .collect();
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.expect("doesn't panic"));
    }
    if results.iter().any(Result::is_err) {
        let error = volume.write(Bytes::new(), Bytes::new(), 0).await.expect_err("a write or sync failed");
        assert!(matches!(error, Error::NotWritable { .. }), "{error}");
        let error = volume.sync().await.expect_err("a write or sync failed");
        assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    }
    for result in results {
        result?;
    }
    // Nobody syncs these, so that only the closing puts them on disk
    for size in [10, 9000] {
        log.write(&volume, size).await?;
    }
    let count = log.chunks.borrow().len();
    Rc::into_inner(volume).expect("no task has it any more").close().await?;
    log.synced(count);
    Ok(())
}

/// Drops the future if it takes longer. Unlike the timeout of compio, it doesn't
/// pick at random which of the two it looks at first, so runs can be repeated.
async fn give_up_after<T>(patience: Duration, future: impl Future<Output = T>) -> Option<T> {
    let sleep = std::pin::pin!(compio::time::sleep(patience));
    match future::select(std::pin::pin!(future), sleep).await {
        future::Either::Left((output, _)) => Some(output),
        future::Either::Right(_) => None,
    }
}

/// Every write is of whole pages, right after the one before.
fn assert_no_page_is_written_twice(disk: Disk, path: &str) {
    let mut end = 0;
    for write in disk.trace(path).iter().filter(|entry| entry.kind == DiskOp::Write) {
        let (offset, len) =
            (write.offset.expect("a write has it"), write.len.expect("a write has it") as u64);
        assert_eq!(offset, end, "{write:?}");
        assert!(len > 0 && len.is_multiple_of(PAGE as u64), "{write:?}");
        end = offset + len;
    }
}

/// The operations of `work`, which differ a little from run to run.
async fn count_ops(disk: Disk, path: &str) -> u64 {
    let filter = OpFilter::any().under(path);
    let before = disk.ops(&filter);
    let log = Rc::default();
    work(path, &log).await.expect("nothing fails");
    let ops = disk.ops(&filter) - before;
    assert_no_page_is_written_twice(disk, path);
    log.check(&open(path).await.expect("opens it"), true).await;
    ops
}

#[compio_sim::test]
async fn test_a_power_cut_loses_no_synced_chunk() {
    let disk = Disk::current();
    let ops = count_ops(disk, "/counted").await;
    assert!(ops > 10, "only {ops} operations to cut");

    let mut cuts = 0;
    for n in 1..=ops {
        for point in [CrashPoint::Before, CrashPoint::After] {
            let path = format!("/{n}-{point:?}");
            let log = Rc::default();
            disk.crash_at(n, point, OpFilter::any().under(&path));
            let result = work(&path, &log).await;
            if disk.is_crashed() {
                cuts += 1;
                disk.restart();
            } else {
                // It needed fewer operations this time
                disk.stop_failing();
                disk.power_loss();
            }
            assert_no_page_is_written_twice(disk, &path);

            let volume = match open(&path).await {
                Ok(volume) => volume,
                Err(error) => {
                    assert!(log.chunks.borrow().is_empty(), "lost the volume: {error}");
                    continue;
                }
            };
            log.check(&volume, false).await;
            let (len, closed) = inspect(&path).await;
            assert_eq!(len, volume.len());
            assert!(closed || result.is_err(), "lost the footer");
            if closed {
                // Nothing before a footer is missing
                log.check(&volume, true).await;
            }
        }
    }
    assert!(cuts >= ops, "only {cuts} cuts");
}

#[compio_sim::test]
async fn test_after_a_failed_operation_nothing_more_is_written_or_synced() {
    let disk = Disk::current();
    let ops = count_ops(disk, "/counted").await;
    for n in 1..=ops {
        let path = format!("/{n}");
        let log = Rc::default();
        disk.fail_at(n, EIO, OpFilter::any().under(&path));
        let result = work(&path, &log).await;
        disk.stop_failing();
        assert_no_page_is_written_twice(disk, &path);
        let failed = disk.trace(&path).iter().any(|entry| entry.result == Some(Err(EIO)));
        assert_eq!(result.is_err(), failed);

        disk.power_loss();
        if let Ok(volume) = open(&path).await {
            log.check(&volume, false).await;
        } else {
            assert!(log.chunks.borrow().is_empty());
        }
    }
}

#[compio_sim::test]
async fn test_a_failed_sync_is_not_forgotten() {
    let disk = Disk::current();
    let log = Rc::new(Log::default());
    disk.set_faults(DiskFaults::new().fsync_failure(0.2));
    for n in 0..20 {
        let path = format!("/{n}");
        // Drops what isn't on disk, and the next sync would succeed
        let _ = work(&path, &log).await;
        disk.power_loss();
        if let Ok(volume) = open(&path).await {
            log.check(&volume, false).await;
        }
        log.chunks.borrow_mut().clear();
    }
}

#[compio_sim::test]
async fn test_the_error_of_a_cancelled_sync_is_not_forgotten() {
    let disk = Disk::current();
    let volume = create("/3.vol").await.expect("creates it");
    let log = Log::default();
    log.write(&volume, 100).await.expect("writes it");
    let syncs = OpFilter::any().kinds([DiskOp::DataSync]);
    let before = disk.ops(&syncs);
    disk.set_faults(DiskFaults::new().fsync_failure(1.0).slow(1.0, Duration::from_millis(1)));
    let cancelled = give_up_after(Duration::from_nanos(1), volume.sync()).await;
    assert!(cancelled.is_none(), "it is not done yet");
    assert_eq!(disk.ops(&syncs) - before, 1, "it has started");

    let error = volume.sync().await.expect_err("the chunk is lost");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    let error = volume.close().await.expect_err("the chunk is lost");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    assert!(!inspect("/3.vol").await.1);
}

#[compio_sim::test]
async fn test_cancelled_writes_harm_nobody() {
    let disk = Disk::current();
    disk.set_faults(DiskFaults::new().cancelled_write_lands(0.5).slow(0.5, Duration::from_micros(500)));
    let volume = Rc::new(create("/3.vol").await.expect("creates it"));
    let log = Rc::new(Log::default());
    let tasks: Vec<_> = (0..8)
        .map(|task| {
            let (volume, log) = (volume.clone(), log.clone());
            compio::runtime::spawn(async move {
                let mut cancelled = 0;
                for _ in 0..20 {
                    let size = below(10_000) as usize;
                    if task % 2 == 0 {
                        log.write(&volume, size).await.expect("nobody cancels it");
                    } else {
                        let patience = Duration::from_micros(below(300));
                        match give_up_after(patience, log.write(&volume, size)).await {
                            Some(result) => result.expect("nothing fails"),
                            None => cancelled += 1,
                        }
                    }
                }
                cancelled
            })
        })
        .collect();
    let mut cancelled = 0;
    for task in tasks {
        cancelled += task.await.expect("doesn't panic");
    }
    assert!(cancelled > 0);
    log.check(&volume, true).await;

    Rc::into_inner(volume).expect("no task has it any more").close().await.expect("closes it");
    assert_no_page_is_written_twice(disk, "/3.vol");
    disk.power_loss();
    log.check(&open("/3.vol").await.expect("opens it"), true).await;
    assert!(inspect("/3.vol").await.1);
}

#[compio_sim::test]
async fn test_a_cancelled_close_goes_on() {
    let disk = Disk::current();
    let volume = create("/3.vol").await.expect("creates it");
    let log = Log::default();
    log.write(&volume, 100).await.expect("writes it");
    disk.set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(1)));
    let cancelled = give_up_after(Duration::from_nanos(1), volume.close()).await;
    assert!(cancelled.is_none(), "it is not done yet");
    compio::time::sleep(Duration::from_secs(1)).await;
    disk.power_loss();
    assert!(inspect("/3.vol").await.1);
    log.check(&open("/3.vol").await.expect("opens it"), true).await;
}

#[compio_sim::test]
async fn test_a_full_disk_stops_the_volume() {
    let disk = Disk::current();
    let volume = create("/3.vol").await.expect("creates it");
    let log = Log::default();
    log.write(&volume, 100).await.expect("writes it");
    disk.set_capacity(disk.usage() + 5000);
    let error = log.write(&volume, 5000).await.expect_err("the disk is full");
    assert!(matches!(error, Error::Io { .. }), "{error}");
    disk.set_capacity(None);
    let error = log.write(&volume, 100).await.expect_err("a write failed");
    assert!(matches!(error, Error::NotWritable { .. }), "{error}");
    log.check(&volume, true).await;
}

#[compio_sim::test]
async fn test_reads_from_a_bad_disk_give_no_wrong_data() {
    let disk = Disk::current();
    let log = Rc::default();
    work("/3.vol", &log).await.expect("nothing fails");
    let volume = open("/3.vol").await.expect("opens it");
    // The bit may also be in an owner, which isn't checked
    disk.set_faults(DiskFaults::new().bit_flip(0.8));
    for chunk in log.chunks.borrow_mut().iter_mut() {
        chunk.synced = false;
    }
    for _ in 0..5 {
        log.check(&volume, false).await;
    }
    disk.set_faults(DiskFaults::new());
    log.check(&volume, true).await;

    let first = log.chunks.borrow()[0].offset;
    disk.latent_error("/3.vol", first.position, 1).expect("it is there");
    let error = volume.read(first).await.expect_err("the disk can't read it");
    assert!(matches!(error, Error::Io { .. }), "{error}");
}

#[compio_sim::test]
async fn test_no_more_is_read_than_needed() {
    let disk = Disk::current();
    let block = 64 * 1024;
    let volume = create("/3.vol").await.expect("creates it");
    let log = Log::default();
    log.write(&volume, 5000).await.expect("writes it");
    log.write(&volume, 10 * block as usize).await.expect("writes it");
    let (small, large) = (log.chunks.borrow()[0].offset, log.chunks.borrow()[1].offset);
    let reads = OpFilter::any().kinds([DiskOp::Read]);

    let before = disk.ops(&reads);
    volume.read(small).await.expect("reads it");
    volume.read_range(large, 5..block).await.expect("reads it");
    assert_eq!(disk.ops(&reads) - before, 2, "one each");

    let before = disk.trace("/3.vol").len();
    volume.read_range(large, 5 * block + 1..5 * block + 2).await.expect("reads it");
    let trace = disk.trace("/3.vol").split_off(before);
    let sizes: Vec<_> = trace.iter().map(|read| read.len.expect("a read has it")).collect();
    assert_eq!(trace.len(), 2);
    assert_eq!(trace[0].at, trace[1].at, "at the same time");
    assert!(sizes.iter().sum::<usize>() < 2 * block as usize, "{sizes:?}");

    // Bad bytes right after the block, which were read with it
    let after = large.position + 64 + 10 * 4 + 6 * block;
    disk.latent_error("/3.vol", after, 1).expect("it is there");
    volume.read_range(large, 5 * block + 1..5 * block + 2).await.expect("doesn't need them");
    let error = volume.read_range(large, 6 * block..6 * block + 1).await.expect_err("needs them");
    assert!(matches!(error, Error::Io { .. }), "{error}");
}

#[compio_sim::test]
async fn test_chunks_that_must_be_synced_share_the_syncs() {
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let count = |kind| disk.ops(&OpFilter::any().under("/volume").kinds([kind]));
    let (writes, syncs) = (count(DiskOp::Write), count(DiskOp::DataSync));
    let log = Log::default();
    let chunks = (0..100).map(|_| async {
        // They come while others are written or synced
        compio::time::sleep(Duration::from_micros(below(300))).await;
        log.write_synced(&volume, 100).await.expect("writes it");
    });
    future::join_all(chunks).await;
    let (writes, syncs) = (count(DiskOp::Write) - writes, count(DiskOp::DataSync) - syncs);
    assert_eq!(writes, syncs);
    assert!(syncs < 50, "{syncs} syncs");
    log.check(&open("/volume").await.expect("opens it"), true).await;
}

/// The CRC of the data tells whether a chunk is there. What a power cut leaves can be cut
/// off, have holes, or pages that are half written.
#[compio_sim::test]
async fn test_a_power_cut_after_writes_without_a_sync_gives_no_wrong_data() {
    let disk = Disk::current();
    let (mut lost, mut behind) = (0, 0);
    for trial in 0..20 {
        let path = format!("/{trial}");
        let volume = create(&path).await.expect("creates it");
        let log = Log::default();
        for _ in 0..below(20) {
            let size = [10, 5000, 70_000][below(3) as usize] + below(100) as usize;
            log.write(&volume, size).await.expect("nothing fails");
        }
        disk.power_loss();
        drop(volume);

        let volume = open(&path).await.expect("its header was synced");
        log.check(&volume, false).await;
        let (mut found, mut damaged) = (Vec::new(), Vec::new());
        let mut chunks = volume.chunks_with_data().await;
        while let Some(chunk) = chunks.next().await {
            match chunk {
                Ok(chunk) => found.push(chunk.offset),
                Err(Error::Damaged { offset, .. }) => damaged.push(offset),
                Err(error) => panic!("{error}"),
            }
        }
        let written = log.chunks.borrow().clone();
        for Written { offset, data, .. } in &written {
            match volume.read_expected(*offset, crc32c::crc32c(data), None).await {
                Ok(read) => {
                    assert_eq!(read, data);
                    // Only its owner may be damaged
                    assert!(found.contains(offset) || damaged.contains(offset), "{offset} isn't found");
                    behind += u32::from(damaged.iter().any(|damaged| damaged < offset));
                }
                Err(Error::NoChunk { .. } | Error::Damaged { .. }) => {
                    lost += 1;
                    let is_told = damaged.iter().any(|damaged| damaged <= offset);
                    assert!(is_told || found.iter().all(|found| found < offset), "nothing tells of {offset}");
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
    assert!(lost > 0 && behind > 0, "{lost} are lost, and {behind} are behind a hole");
}

#[compio_sim::test]
async fn test_a_flush_holds_up_no_write() {
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let log = Log::default();
    let syncs = OpFilter::any().under("/volume").kinds([DiskOp::DataSync]);
    log.write(&volume, 100).await.expect("writes it");
    disk.pause_at(1, Duration::from_secs(60), syncs.clone());
    let before = disk.ops(&syncs);
    let mut flush = Box::pin(volume.flush());
    for size in [100, 5000, 70_000] {
        let write = give_up_after(Duration::from_secs(1), async {
            // Also starts the flush
            assert!(give_up_after(Duration::from_millis(1), flush.as_mut()).await.is_none());
            log.write(&volume, size).await.expect("writes it");
        });
        write.await.expect("doesn't wait");
    }
    flush.as_mut().await.expect("the disk works");
    log.synced(1);
    volume.flush().await.expect("the disk works");
    log.synced(4);
    assert_eq!(disk.ops(&syncs) - before, 2);
    // Nothing was written since
    volume.flush().await.expect("has nothing to do");
    assert_eq!(disk.ops(&syncs) - before, 2);

    drop(flush);
    drop(volume);
    disk.power_loss();
    log.check(&open("/volume").await.expect("opens it"), true).await;
}

#[compio_sim::test]
async fn test_a_flush_waits_for_a_sync_that_runs_already() {
    let disk = Disk::current();
    let syncs = OpFilter::any().kinds([DiskOp::DataSync]);
    for with_task in [false, true] {
        let volume = create(if with_task { "/volume-1" } else { "/volume-2" }).await.expect("creates it");
        let log = Log::default();
        log.write(&volume, 100).await.expect("writes it");
        disk.pause_at(1, Duration::from_secs(60), syncs.clone());
        let started = Instant::now();
        let first = async { if with_task { volume.sync().await } else { volume.flush().await } };
        let second = async {
            compio::time::sleep(Duration::from_secs(1)).await;
            volume.flush().await.expect("the disk works");
            assert!(started.elapsed() >= Duration::from_secs(60), "nothing was on disk before");
        };
        future::join(first, second).await.0.expect("the disk works");
        // What comes while it runs needs another one
        log.write(&volume, 100).await.expect("writes it");
        let before = disk.ops(&syncs);
        volume.flush().await.expect("the disk works");
        assert_eq!(disk.ops(&syncs) - before, 1);
        volume.close().await.expect("closes it");
    }
}

#[compio_sim::test]
async fn test_when_a_flush_fails_all_is_over_at_once() {
    let disk = Disk::current();
    disk.set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(5)));
    let syncs = OpFilter::any().kinds([DiskOp::DataSync]);
    for trial in 0..20 {
        let path = format!("/{trial}");
        let volume = create(&path).await.expect("creates it");
        let log = Log::default();
        log.write(&volume, 100).await.expect("writes it");
        // Only one sync hears of it, and the next ones would succeed
        disk.fail_at(1, EIO, syncs.clone());
        let later = async |write: bool| {
            compio::time::sleep(Duration::from_micros(below(500))).await;
            if write { log.write_synced(&volume, 100).await } else { volume.sync().await }
        };
        let (flushed, written, synced) = future::join3(volume.flush(), later(true), later(false)).await;
        assert!(matches!(flushed, Err(Error::Io { .. })), "{flushed:?}");
        assert!(written.is_err() && synced.is_err(), "{written:?}, {synced:?}");
        let error = log.write(&volume, 1).await.expect_err("it is over");
        assert!(matches!(error, Error::NotWritable { .. }), "{error}");
        let _ = volume.close().await.expect_err("it gets no end");
        assert!(!inspect(&path).await.1);
        disk.stop_failing();
    }
}

/// Creates a volume of batches that have 100 chunks each.
async fn volume_of(batches: usize) -> (Volume, Vec<Offset>) {
    let options = ShelfOptions {
        id: ShelfId::new(1),
        uuid: Uuid::from_u128(7),
        disk: ouroblob_types::Disk::Ssd,
        create: true,
    };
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
    let (volume, offsets) = volume_of(50).await;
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
    let (volume, offsets) = volume_of(3).await;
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

#[compio_sim::test]
async fn test_writes_wait_when_the_disk_is_behind() {
    const SIZE: usize = 8 << 20;
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let syncs = OpFilter::any().under("/volume").kinds([DiskOp::DataSync]);
    let data = Bytes::from(vec![7; SIZE]);
    let write = async || volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await;
    // The first sync starts without being asked for, and takes long
    let minute = Duration::from_secs(60);
    disk.pause_at(1, minute, syncs.clone());
    for _ in 0..4 {
        give_up_after(minute / 2, write()).await.expect("doesn't wait").expect("writes it");
    }
    let start = std::time::Instant::now();
    write().await.expect("writes it, once there is room");
    assert!(start.elapsed() > minute / 2, "it took {:?}", start.elapsed());
    // Everybody hears of a sync that fails
    disk.fail_at(1, EIO, syncs);
    let mut failed = false;
    for _ in 0..8 {
        failed |= give_up_after(minute, write()).await.expect("nobody waits forever").is_err();
    }
    assert!(failed);
}

#[compio_sim::test]
async fn test_small_chunks_need_not_wait_for_large_ones() {
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let minutes = Duration::from_secs(10 * 60);
    disk.pause_at(1, minutes, OpFilter::any().under("/volume").kinds([DiskOp::DataSync]));
    let write = async |size: usize| {
        let data = Bytes::from(vec![7; size]);
        volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await.expect("writes it");
    };
    let (large, second) = (8 << 20, Duration::from_secs(1));
    let mut waiting = Box::pin(join_all((0..6).map(|_| write(large))));
    assert!(give_up_after(second, &mut waiting).await.is_none());
    // No sync has ended, and the large ones wait for that
    let mut written = 0;
    while give_up_after(second, write(100_000)).await.is_some() {
        written += 1;
    }
    // The next ones wait, too, so that the large ones get their turn
    assert!((30..50).contains(&written), "{written}");
    waiting.await;
}

#[compio_sim::test]
async fn test_large_chunks_get_their_turn_among_many_small_ones() {
    let volume = create("/volume").await.expect("creates it");
    Disk::current().set_faults(DiskFaults::new().slow(1.0, Duration::from_millis(20)));
    let write = async |size: usize| {
        let data = Bytes::from(vec![7; size]);
        volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await.expect("writes it");
    };
    let small = join_all((0..64).map(async |_| {
        loop {
            write(100_000).await;
        }
    }));
    let large = async {
        for _ in 0..10 {
            write(8 << 20).await;
        }
    };
    let large = give_up_after(Duration::from_secs(10), large);
    match future::select(std::pin::pin!(large), small).await {
        future::Either::Left((large, _)) => large.expect("each gets its turn"),
        future::Either::Right(_) => unreachable!("they never end"),
    }
}

#[compio_sim::test]
async fn test_a_disk_that_hangs_keeps_no_data_of_those_who_gave_up() {
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let hour = Duration::from_secs(60 * 60);
    disk.pause_at(1, hour, OpFilter::any().under("/volume").kinds([DiskOp::DataSync]));
    let mut waiting = Vec::new();
    for number in 0..20 {
        let data = Bytes::from(vec![number; 8 << 20]);
        let write = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data));
        if give_up_after(Duration::from_secs(1), write).await.is_none() {
            waiting.push(data);
        }
    }
    assert!(waiting.len() > 10, "only {} had to wait", waiting.len());
    let last = waiting.pop().expect("it is there");
    assert!(waiting.iter().all(Bytes::is_unique));
    // Nobody has come after the last one
    assert!(!last.is_unique());
}

#[compio_sim::test]
async fn test_a_sync_that_somebody_waits_for_is_the_only_one() {
    let disk = Disk::current();
    let volume = create("/volume").await.expect("creates it");
    let syncs = OpFilter::any().under("/volume").kinds([DiskOp::DataSync]);
    let before = disk.ops(&syncs);
    let data = Bytes::from(vec![7; 8 << 20]);
    let write = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data));
    let (written, synced) = future::join(write, volume.sync()).await;
    written.expect("writes it");
    synced.expect("syncs it");
    assert_eq!(disk.ops(&syncs) - before, 1);
}

#[compio_sim::test]
async fn test_the_volumes_of_a_shelf_share_what_may_be_in_memory() {
    let disk = Disk::current();
    let lock = Arc::new(Lock::take(&Directory::open("/").await.expect("it is there")).await.expect("free"));
    let volume = create_on("/volume", lock.clone()).await.expect("creates it");
    let hour = Duration::from_secs(60 * 60);
    disk.pause_at(1, hour, OpFilter::any().under("/volume").kinds([DiskOp::DataSync]));
    // As if there were 64
    let _others: Vec<_> = (100..163).map(|id| Writing::new(lock.clone(), VolumeId::new(id))).collect();
    let data = Bytes::from(vec![7; 1 << 20]);
    let mut written = 0;
    for _ in 0..10 {
        let write = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data));
        written += i32::from(give_up_after(Duration::from_secs(1), write).await.is_some());
    }
    // Each has 4 MiB of the 256 for all, and a bit of that is no data
    assert_eq!(written, 3);
}
