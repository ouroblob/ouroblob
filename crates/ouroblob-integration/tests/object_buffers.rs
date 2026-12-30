//! How much clients keep in memory of the objects that they read and write.
#![cfg(compio_sim)]

use std::time::Duration;

use compio::time::sleep;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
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
