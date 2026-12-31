//! Clients that store objects on several nodes.
#![cfg(compio_sim)]

use std::time::Duration;

use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::rand::below;
use futures_util::future::join_all;
use ouroblob::objects::ByteRange;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::NewPart;
use ouroblob_catalog::NewUpload;
use ouroblob_catalog::Read;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;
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

/// Writes an object from parts of these sizes, which have its bytes one after the other.
async fn write_parts(scene: &ObjectScene, seed: u64, sizes: &[u64]) -> Content {
    let options = UploadOptions::default();
    let upload = scene.client.upload_create(BUCKET, "a", options).await.expect("the store works");
    let content = Content { seed, size: sizes.iter().sum() };
    let (mut parts, mut start) = (Vec::new(), 0);
    for (size, number) in sizes.iter().zip(1..) {
        let mut writer = scene.client.upload_writer(&upload, number).await.expect("it is there");
        writer.write(content.bytes(start..start + size)).await.expect("the nodes work");
        writer.close("part", None).await.expect("the store works");
        parts.push((number, "part".to_owned()));
        start += size;
    }
    scene.client.upload_complete(&upload, &parts, "etag", None, None).await.expect("the store works");
    content
}

#[compio_sim::test]
async fn test_a_reader_goes_on_with_parts_that_are_replaced_or_deleted() {
    let scene = ObjectScene::start(3, 3).await;
    let sizes = || (0..below(20) + 1).map(|_| 1 + below(1 << 16)).collect::<Vec<_>>();
    for is_deleted in [false, true] {
        let content = write_parts(&scene, 1, &sizes()).await;
        let range = below(content.size)..content.size;
        let options = ReaderOptions { range: Some(ByteRange::From(range.start)) };
        let mut readers = Vec::new();
        for options in [ReaderOptions::default(), options] {
            readers.push(scene.client.object_reader(BUCKET, "a", options).await.expect("it is there"));
        }
        if is_deleted {
            scene.client.object_delete(BUCKET, "a", None).await.expect("the store works");
        } else {
            write_parts(&scene, 2, &sizes()).await;
        }
        for (reader, range) in readers.into_iter().zip([0..content.size, range]) {
            content.check(reader, range).await.expect("reads the one it has opened");
        }
    }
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
    let upload = catalog.upload_create(BUCKET, "c", NewUpload::default()).await.expect("works");
    let new = NewPart { size: content.size, chunks: before.clone(), ..NewPart::default() };
    catalog.part_commit(BUCKET, "c", upload, 1, new).await.expect("works");
    let parts = [(1, String::new())];
    let etag = String::new();
    catalog.upload_complete(BUCKET, "c", upload, &parts, etag, None, Condition::None).await.expect("works");

    let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works").expect("is there");
    let owners = [ChunkOwner::object(bucket.id, "b"), ChunkOwner::part(upload, 1)];
    for (name, owner) in ["b", "c"].into_iter().zip(owners) {
        let open = async || {
            let reader = scene.client.object_reader(BUCKET, name, ReaderOptions::default()).await;
            reader.expect("it is there")
        };
        let error = content.check(open().await, 0..content.size).await.expect_err("nothing is there");
        assert!(matches!(error, Error::Unreadable { .. }), "{error:?}");
        let reader = open().await;
        let owner = owner.expect("the names are fine");
        for (old, new) in before.iter().zip(&chunks) {
            assert!(
                catalog
                    .chunk_replace(&owner, &old.offsets, &new.offsets, Stopwatch::start(), MAX_WRITE_TIME)
                    .await
                    .expect("works")
            );
        }
        content.check(reader, 0..content.size).await.expect("finds them");
    }
}

#[compio_sim::test]
async fn test_one_good_copy_is_enough() {
    let scene = ObjectScene::start(3, 3).await;
    for _ in 0..5 {
        scene.write(Content::large(2)).await.expect("the nodes work");
    }
    for node in scene.nodes.iter().skip(1) {
        node.cut_power();
        let disk = Disk::from_machine(node.machine());
        let mut image = disk.snapshot();
        for file in image.list().into_iter().filter(|path| path.extension().is_some_and(|name| name == "vol"))
        {
            let size = image.read(&file).expect("it is a file").len() as u64;
            for _ in 0..size >> 20 {
                // Not the start, so that there still is a volume
                let start = 4096 + below(size - 8192);
                image.corrupt(&file, start as usize..(start + 1 + below(4096)) as usize);
            }
        }
        disk.boot(&image);
        node.restart();
    }
    scene.until_ready().await;
    scene.check().await;
}

#[compio_sim::test]
async fn test_a_disk_that_was_put_back_gives_nobody_the_data_of_others() {
    let scene = ObjectScene::start(3, 3).await;
    // The client reads from this one first, as they are in the same zone
    let node = &scene.nodes[1];
    let disk = Disk::from_machine(node.machine());
    // It knows its shelves, but has nothing on them
    let before = disk.snapshot();
    // Each takes a page of its own, so that others get the same places
    let content = |seed| Content { seed, size: 1000 };
    for seed in 0..10 {
        scene.write(content(seed)).await.expect("the nodes work");
    }
    node.cut_power();
    disk.boot(&before);
    node.restart();
    scene.until_ready().await;
    for seed in 10..40 {
        // The client may still have its old connection
        if scene.write(content(seed)).await.is_err() {
            sleep(Duration::from_secs(1)).await;
        }
    }
    // Until the client forgets that it was gone
    sleep(Duration::from_secs(11)).await;
    scene.check().await;
}

#[compio_sim::test]
async fn test_what_was_written_for_a_deleted_bucket_is_written_again_for_the_new_one() {
    let scene = ObjectScene::start(3, 3).await;
    let catalog = MemoryCatalog::new(scene.store.connect());
    for (content, works) in [(Content { seed: 1, size: 0 }, true), (Content { seed: 2, size: 5000 }, false)] {
        let writer = scene.client.object_writer(BUCKET, "a", WriterOptions::default()).await;
        let mut writer = writer.expect("the bucket is there");
        // Through another gateway
        catalog.bucket_delete(BUCKET).await.expect("it is empty");
        catalog.bucket_create(BUCKET).await.expect("creates it");
        writer.write(content.bytes(0..content.size)).await.expect("the nodes work");
        match writer.close("etag", None).await {
            Ok(_) => assert!(works, "its chunks are for the old bucket"),
            Err(error) => assert!(!works && matches!(error, Error::BucketReplaced { .. }), "{error:?}"),
        }
        write(&scene, content).await;
        catalog.object_delete(BUCKET, "a", None).await.expect("deletes it").expect("it was there");
    }
}
