//! How much clients keep in memory of the objects that they read and write.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::rand::below;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::future::try_join_all;
use ouroblob::objects::BufferBudget;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Contents;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::StorageNode;

const MIB: u64 = 1 << 20;

/// Writes the object `a` with these bytes.
async fn write(scene: &ObjectScene, content: Content) {
    let writer = scene.client.object_writer(BUCKET, "a", WriterOptions::default()).await;
    let mut writer = writer.expect("the bucket is there");
    writer.write(content.bytes(0..content.size)).await.expect("the nodes work");
    writer.close("etag", None).await.expect("the store works");
}

#[compio_sim::test]
async fn test_a_reader_that_takes_little_gets_little_ahead() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 24 * MIB }).await;
    let reader = scene.client.object_reader(BUCKET, "a", ReaderOptions::default()).await;
    let mut reader = reader.expect("it is there");
    let mut taken = 0;
    while taken < 3 * MIB {
        taken += reader.read().await.expect("the nodes work").expect("there is more").len() as u64;
    }
    sleep(Duration::from_secs(60)).await;
    // What it can still read then was in memory
    scene.nodes.iter().for_each(|node| node.kill());
    let mut ahead = 0;
    while let Ok(Some(piece)) = reader.read().await {
        ahead += piece.len() as u64;
    }
    assert!(ahead <= 4 * MIB, "{ahead} bytes were read ahead of {taken}");
}

/// Reads and writes objects with this budget, many at once, while one reader has read
/// ahead and takes no more. Returns the most that all together had in memory.
async fn peak(budget: &BufferBudget) -> u64 {
    let scene = ObjectScene::start(3, 3).await;
    let content = Content { seed: 1, size: 10 * MIB };
    write(&scene, content).await;
    let client = scene.client.clone().with_buffers(budget.clone());
    let open = async || {
        let reader = client.object_reader(BUCKET, "a", ReaderOptions::default()).await;
        reader.expect("it is there")
    };
    let mut idle = open().await;
    for _ in 0..3 {
        idle.read().await.expect("the nodes work");
    }

    let reads = (0..3).map(|_| async { content.check(open().await, 0..content.size).await });
    let writes = (0..3).map(|number| {
        let (client, name) = (&client, format!("b{number}"));
        async move {
            let mut writer = client.object_writer(BUCKET, &name, WriterOptions::default()).await?;
            for piece in content.pieces(0..content.size) {
                writer.write(piece).await?;
            }
            writer.close("etag", None).await?;
            let reader = client.object_reader(BUCKET, &name, ReaderOptions::default()).await?;
            content.check(reader, 0..content.size).await
        }
    });
    let work = pin!(join(try_join_all(reads), try_join_all(writes)));
    let peak = Cell::new(0);
    let watch = pin!(async {
        loop {
            peak.set(budget.used().max(peak.get()));
            sleep(Duration::from_millis(1)).await;
        }
    });
    let Either::Left(((read, written), _)) = select(work, watch).await;
    read.expect("the nodes work");
    written.expect("the nodes work");
    drop(idle);
    // The last copies may come later
    scene.client.until_copied().await;
    assert_eq!(budget.used(), 0, "some is never given back");
    peak.get()
}

/// Lets the disk of a node take so long for each operation, at most.
fn slow_down(node: &StorageNode, delay: Duration) {
    Disk::from_machine(node.machine()).set_faults(DiskFaults::new().slow(1.0, delay));
}

/// Returns how many copies each chunk of an object has, as the catalog knows them.
async fn copies(scene: &ObjectScene, name: &str) -> Vec<usize> {
    let catalog = MemoryCatalog::new(scene.store.connect());
    let object = catalog.object_get(BUCKET, name, Read::Fresh).await.expect("works").expect("is there");
    let Contents::Chunks(chunks) = object.contents else { panic!("it has parts") };
    chunks.iter().map(|chunk| chunk.offsets.len()).collect()
}

#[compio_sim::test]
async fn test_slow_disks_make_writers_slower_and_cost_no_copies() {
    const WRITERS: u64 = 64;
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.nodes.iter().for_each(|node| slow_down(node, Duration::from_millis(500)));
    let budget = BufferBudget::new(64 * MIB);
    let client = scene.client.clone().with_buffers(budget.clone());
    let content = Content { seed: 2, size: 4 * MIB };
    let peak = Cell::new(0);
    let refused = Cell::new(0);
    join_all((0..WRITERS).map(async |number| {
        let name = format!("b{number}");
        // As clients do that are told to come back later
        loop {
            let written = async {
                let mut writer = client.object_writer(BUCKET, &name, WriterOptions::default()).await?;
                for piece in content.pieces(0..content.size) {
                    writer.write(piece).await?;
                    peak.set(budget.used().max(peak.get()));
                }
                writer.close("etag", None).await
            };
            match written.await {
                Ok(_) => break,
                Err(Error::Busy) => refused.update(|refused| refused + 1),
                Err(error) => panic!("{name}: {error}"),
            }
        }
    }))
    .await;
    client.until_copied().await;
    let mut complete = 0;
    for number in 0..WRITERS {
        let copies = copies(&scene, &format!("b{number}")).await;
        complete += u64::from(copies.iter().all(|copies| *copies == 3));
    }
    let peak = peak.get() / MIB;
    println!("{complete} of {WRITERS} have three copies, {peak} MiB at most, {refused:?} refused");
    assert_eq!(complete, WRITERS);
    // Each writer always has a small chunk
    assert!(peak <= 64 + WRITERS, "{peak} MiB");
}

#[compio_sim::test]
async fn test_small_objects_are_fast_while_large_ones_wait() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.nodes.iter().for_each(|node| slow_down(node, Duration::from_secs(1)));
    let write = async |name: String, content: Content| {
        let start = Instant::now();
        let writer = scene.client.object_writer(BUCKET, &name, WriterOptions::default()).await;
        let mut writer = writer.expect("the bucket is there");
        writer.write(content.bytes(0..content.size)).await?;
        writer.close("etag", None).await?;
        Ok::<_, Error>(start.elapsed())
    };
    // They take the disks many seconds
    let mut large = pin!(join_all((0..16).map(async |number| {
        // It may hear that it should come back later
        _ = write(format!("large{number}"), Content { seed: 2, size: 8 * MIB }).await;
    })));
    let small = async {
        sleep(Duration::from_secs(2)).await;
        let mut times = Vec::new();
        // Some are announced, and some not
        for (number, size) in [10_000, 300_000, 10_000, 300_000].into_iter().enumerate() {
            times.push(write(format!("small{number}"), Content { seed: 3, size }).await.expect("has room"));
        }
        times
    };
    match select(pin!(small), &mut large).await {
        Either::Left((times, _)) => {
            println!("{times:?} for small objects");
            assert!(times.iter().all(|time| *time < Duration::from_secs(4)), "{times:?}");
        }
        Either::Right(_) => panic!("the large ones were done first"),
    }
}

#[compio_sim::test]
async fn test_what_is_stored_is_answered_soon_also_without_memory() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.client.until_copied().await;
    // It goes on all the time, but is far behind the others
    slow_down(&scene.nodes[0], Duration::from_secs(4));
    let budget = BufferBudget::new(16 * MIB);
    let client = scene.client.clone().with_buffers(budget.clone());
    let content = Content { seed: 2, size: 4 * MIB };
    let longest = Cell::new(Duration::ZERO);
    let peak = Cell::new(0);
    join_all((0..8).map(async |writer| {
        for number in 0..3 {
            let name = format!("b{writer}-{number}");
            let writer = client.object_writer(BUCKET, &name, WriterOptions::default()).await;
            let mut writer = writer.expect("the bucket is there");
            for piece in content.pieces(0..content.size) {
                writer.write(piece).await.expect("two nodes are fast");
                peak.set(budget.used().max(peak.get()));
            }
            let start = Instant::now();
            writer.close("etag", None).await.expect("two nodes are fast");
            longest.set(start.elapsed().max(longest.get()));
        }
    }))
    .await;
    let mut complete = 0;
    client.until_copied().await;
    for writer in 0..8 {
        for number in 0..3 {
            let copies = copies(&scene, &format!("b{writer}-{number}")).await;
            complete += u64::from(copies.iter().all(|copies| *copies == 3));
        }
    }
    let (longest, peak) = (longest.get(), peak.get() / MIB);
    println!("answers took {longest:?} at most, {complete} of 24 have three copies, {peak} MiB at most");
    assert!(longest < Duration::from_secs(7), "{longest:?}");
    // What the writers always have, and what goes on after an answer
    assert!(peak <= 16 + 8 + 4, "{peak} MiB");
}

/// Data that counts as long as somebody has it.
struct Counted {
    data: Vec<u8>,
    held: Arc<AtomicU64>,
}

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.held.fetch_sub(self.data.len() as u64, Relaxed);
    }
}

#[compio_sim::test]
async fn test_a_node_without_room_stops_nobody_and_keeps_no_data() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.client.until_copied().await;
    slow_down(&scene.nodes[0], Duration::from_secs(60 * 60));
    upload_without_room(&scene).await;
}

#[compio_sim::test]
async fn test_a_node_that_hangs_with_an_older_copy_is_not_waited_for_twice() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.client.until_copied().await;
    slow_down(&scene.nodes[0], Duration::from_secs(60 * 60));
    // Its last copy hangs, too. Once the client gives it up, there is room for the next one
    write(&scene, Content { seed: 2, size: 1000 }).await;
    sleep(Duration::from_millis(below(9000))).await;
    upload_without_room(&scene).await;
}

#[compio_sim::test]
async fn test_a_node_that_is_only_slow_gets_all_copies() {
    let scene = ObjectScene::start(3, 3).await;
    write(&scene, Content { seed: 1, size: 1000 }).await;
    write(&scene, Content { seed: 3, size: 100_000 }).await;
    scene.client.until_copied().await;
    // A sync and then a write are done in less than the 10 seconds after which it would count as
    // one that hangs
    slow_down(&scene.nodes[0], Duration::from_secs(4));
    let client = scene.client.clone().with_buffers(BufferBudget::new(32 * MIB));
    let content = Content { seed: 2, size: 80 * MIB };
    let writer = client.object_writer(BUCKET, "large", WriterOptions::default()).await;
    let mut writer = writer.expect("the bucket is there");
    for piece in content.pieces(0..content.size) {
        writer.write(piece).await.expect("the nodes work");
    }
    writer.close("etag", None).await.expect("the nodes work");
    client.until_copied().await;
    let copies = copies(&scene, "large").await;
    assert!(copies.iter().all(|copies| *copies == 3), "{copies:?}");
}

/// Uploads much, with little memory, while the disk of one node hangs.
async fn upload_without_room(scene: &ObjectScene) {
    let budget = BufferBudget::new(64 * MIB);
    let client = scene.client.clone().with_buffers(budget.clone());
    let writer = client.object_writer(BUCKET, "large", WriterOptions::default()).await;
    let mut writer = writer.expect("the bucket is there");
    let held = Arc::<AtomicU64>::default();
    let (start, mut longest, mut peak) = (Instant::now(), Duration::ZERO, 0);
    for _ in 0..20 {
        held.fetch_add(8 * MIB, Relaxed);
        let piece = Counted { data: vec![7; 8 << 20], held: held.clone() };
        let before = Instant::now();
        writer.write(Bytes::from_owner(piece)).await.expect("two nodes work");
        longest = longest.max(before.elapsed());
        peak = held.load(Relaxed).max(peak);
        // What counts is what is there, but for what is cut into smaller chunks
        assert!(held.load(Relaxed) <= budget.used() + 8 * MIB);
    }
    writer.close("etag", None).await.expect("two nodes work");
    let copies = copies(scene, "large").await;
    let complete = copies.iter().filter(|copies| **copies == 3).count();
    let (took, peak, chunks) = (start.elapsed(), peak / MIB, copies.len());
    println!("{took:?} for 160 MiB, {longest:?} at most for 8, {peak} MiB at most, {complete} of {chunks}");
    assert!(longest < Duration::from_secs(12), "{longest:?}");
    assert!(took < Duration::from_secs(40), "{took:?}");
    assert!(peak <= 64 + 8, "{peak} MiB");
    assert!(copies.iter().all(|copies| *copies >= 2));
    assert!(complete < chunks / 2, "{complete} of {chunks}");
}

#[compio_sim::test]
async fn test_a_budget_that_is_used_up_makes_nobody_fail() {
    // 4 readers and 3 writers always have a little, a writer also while the last copy of the
    // chunk before is on its way. The budget holds for the rest
    let limit = 4 * MIB;
    let used = peak(&BufferBudget::new(limit)).await;
    assert!(used <= limit + 10 * MIB, "{used} of {limit}");
    let used = peak(&BufferBudget::new(1 << 40)).await;
    assert!(used > 16 * MIB, "only {used}");
}
