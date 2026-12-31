//! How much clients keep in memory of the objects that they read and write.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::pin::pin;
use std::time::Duration;

use compio::time::sleep;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use futures_util::future::try_join_all;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_sdk::BufferBudget;
use ouroblob_sdk::ReaderOptions;
use ouroblob_sdk::WriterOptions;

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
    assert_eq!(budget.used(), 0, "some is never given back");
    peak.get()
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
