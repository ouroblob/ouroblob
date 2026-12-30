//! Clients that store objects on several nodes.
#![cfg(compio_sim)]

use futures_util::future::join_all;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::Read;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_sdk::Error;
use ouroblob_sdk::ReaderOptions;
use ouroblob_sdk::WriterOptions;
use ouroblob_types::Offset;
use ouroblob_types::VolumeId;

#[compio_sim::test]
async fn test_what_is_written_can_be_read() {
    for replicas in [1, 3] {
        let scene = ObjectScene::start(3, replicas).await;
        scene.write(Content::large(3)).await.expect("writes it");
        // Many small ones at once
        let writes = (0..30).map(|_| scene.write(Content::small()));
        assert!(join_all(writes).await.into_iter().all(|written| written.is_ok()));
        scene.check().await;
    }
}

async fn write(scene: &ObjectScene, content: Content) {
    let writer = scene.client.object_writer(BUCKET, "a", WriterOptions::default()).await;
    let mut writer = writer.expect("the bucket is there");
    writer.write(content.bytes(0..content.size)).await.expect("the nodes work");
    writer.close("etag", None).await.expect("the store works");
}

#[compio_sim::test]
async fn test_a_reader_goes_on_with_an_object_that_is_replaced_or_deleted() {
    let scene = ObjectScene::start(3, 3).await;
    let (first, second) = (Content::large(6), Content::small());
    write(&scene, first).await;
    let open = async || {
        scene.client.object_reader(BUCKET, "a", ReaderOptions::default()).await.expect("it is there")
    };
    let reader = open().await;
    write(&scene, second).await;
    first.check(reader, 0..first.size).await.expect("reads the one it has opened");
    let reader = open().await;
    scene.client.object_delete(BUCKET, "a", None).await.expect("the store works");
    second.check(reader, 0..second.size).await.expect("reads the one it has opened");
}

#[compio_sim::test]
async fn test_a_reader_finds_chunks_that_have_moved() {
    let scene = ObjectScene::start(3, 3).await;
    let catalog = MemoryCatalog::new(scene.store.connect());
    let content = Content { seed: 7, size: 20 << 20 };
    write(&scene, content).await;
    let object = catalog.object_get(BUCKET, "a", Read::Fresh).await.expect("works").expect("is there");
    let Contents::Chunks(chunks) = object.contents else { panic!("it has parts") };
    // The same, but as if it had been in other volumes before
    let mut before = chunks.clone();
    for offset in before.iter_mut().flat_map(|chunk| &mut chunk.offsets) {
        *offset = Offset { volume: VolumeId::new(offset.volume.get() + 1000), ..*offset };
    }
    let new = NewObject { size: content.size, chunks: before.clone(), ..NewObject::default() };
    catalog.object_commit(BUCKET, "b", new, Condition::None).await.expect("works");

    let open = async || {
        scene.client.object_reader(BUCKET, "b", ReaderOptions::default()).await.expect("it is there")
    };
    let error = content.check(open().await, 0..content.size).await.expect_err("nothing is there");
    assert!(matches!(error, Error::Unreadable { .. }), "{error:?}");
    let reader = open().await;
    let owner = ChunkOwner::object(BUCKET, "b").expect("the names are fine");
    for (old, new) in before.iter().zip(&chunks) {
        assert!(catalog.chunk_replace(&owner, &old.offsets, &new.offsets).await.expect("works"));
    }
    content.check(reader, 0..content.size).await.expect("finds them");
}
