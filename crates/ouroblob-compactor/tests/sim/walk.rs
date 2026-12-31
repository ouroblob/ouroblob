//! What is found by going through everything.

use std::time::Duration;

use compio::time::sleep;
use ouroblob_catalog::BucketChange;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::ExpiryRule;
use ouroblob_catalog::NewPart;
use ouroblob_catalog::NewUpload;
use ouroblob_catalog::Read;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
use ouroblob_meta::WriteFault;

use crate::client::BUCKET;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::long;
use crate::scene::options;

#[compio_sim::test]
async fn test_an_object_without_any_part_is_deleted() {
    let scene = Scene::new(3).await;
    scene.upload("broken").await;
    scene.upload("whole").await;
    scene.put("simple", Duration::ZERO).await;
    let object = scene.client.object_get("broken").await.expect("it is there");
    let Contents::Parts { upload, parts } = object.contents else { panic!("it was uploaded") };
    let store = scene.store.connect();
    for part in parts {
        let key = format!("part:{upload}:{:05}", part.number);
        let record = store.record_get(&key).await.expect("works").expect("it is there");
        assert!(store.record_delete(&key, record.version).await.expect("works"));
    }
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 40).await;
    assert!(scene.client.object_get("broken").await.is_some(), "it is too young");
    rounds(&compactor, 60).await;
    assert!(scene.client.object_get("broken").await.is_none());
    for name in ["whole", "simple"] {
        scene.read_once(name, Duration::ZERO).await;
    }
}

#[test]
fn test_what_is_old_is_deleted_by_the_rules_of_its_bucket() {
    long("what_is_old_is_deleted", what_is_old_is_deleted);
}

async fn what_is_old_is_deleted() {
    let scene = Scene::new(3).await;
    let catalog = &scene.client.catalog;
    for name in ["logs/simple", "other"] {
        scene.put(name, Duration::ZERO).await;
    }
    scene.upload("logs/parts").await;
    let start = async |name| catalog.upload_create(BUCKET, name, NewUpload::default()).await.expect("works");
    let (old, kept) = (start("logs/started").await, start("started").await);
    let days = Some(1);
    let prefix = "logs/".to_owned();
    let rule = ExpiryRule {
        is_enabled: true,
        prefix,
        object_days: days,
        upload_days: days,
        ..ExpiryRule::default()
    };
    catalog.bucket_configure(BUCKET, BucketChange::Expiry(vec![rule])).await.expect("configures it");
    let (meta, compactor) = scene.compactor(options(), 0.0);
    meta.config_set(CLUSTER_FORMAT, 1).await.expect("works");
    let names = async || {
        let objects = catalog.object_list(BUCKET, "", "", "", 10).await.expect("works").objects;
        objects.into_iter().map(|(name, _)| name).collect::<Vec<_>>()
    };
    rounds(&compactor, 200).await;
    assert_eq!(names().await.len(), 3, "they are too young");

    sleep(2 * 24 * 60 * 60 * SECOND).await;
    scene.put("logs/new", Duration::ZERO).await;
    rounds(&compactor, 200).await;
    assert_eq!(names().await.len(), 4, "an older version may still run");
    meta.config_set(CLUSTER_FORMAT, 2).await.expect("works");
    rounds(&compactor, 400).await;
    assert_eq!(names().await, ["logs/new", "other"]);
    assert!(catalog.upload_get(BUCKET, "logs/started", old).await.expect("works").is_none());
    assert!(catalog.upload_get(BUCKET, "started", kept).await.expect("works").is_some());
    for name in ["logs/new", "other"] {
        scene.read_once(name, Duration::ZERO).await;
        scene.delete(name).await;
    }

    // A volume of which half is used stays, so only without the others all of the space must be free
    for node in scene.nodes() {
        node.close().await;
    }
    rounds(&compactor, 400).await;
    for node in scene.nodes() {
        assert_eq!(node.volumes().await.expect("the node runs"), [], "something is left");
    }
}

/// A client that stops at the wrong moment can write an object to a bucket that was just
/// deleted.
#[compio_sim::test]
async fn test_what_is_left_of_a_deleted_bucket_is_freed() {
    let scene = Scene::new(3).await;
    scene.put("left", Duration::ZERO).await;
    let catalog = &scene.client.catalog;
    let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works").expect("it is there");
    let key = ChunkOwner::object(bucket.id, "left").expect("the name is fine").to_string();
    let store = scene.store.connect();
    let record = store.record_get(&key).await.expect("works").expect("it is there");
    scene.delete("left").await;
    catalog.bucket_delete(BUCKET).await.expect("it is empty");
    store.record_put(&key, record.value.to_vec(), None).await.expect("works").expect("it is gone");
    catalog.bucket_create(BUCKET).await.expect("works");
    // Each in volumes of its own
    for node in scene.nodes() {
        node.close().await;
    }
    scene.put("new", Duration::ZERO).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 40).await;
    assert!(store.record_get(&key).await.expect("works").is_some(), "it is too young");
    let numbers = rounds(&compactor, 200).await;
    assert!(store.record_get(&key).await.expect("works").is_none());
    assert_eq!(numbers.iter().map(|numbers| numbers.volumes_freed).sum::<u64>(), 3);
    scene.check(3).await;
}

#[compio_sim::test]
async fn test_a_damaged_volume_stays_while_an_upload_with_it_is_completed() {
    let scene = Scene::new(3).await;
    let (catalog, name) = (&scene.client.catalog, "cat.jpg");
    let upload = catalog.upload_create(BUCKET, name, NewUpload::default()).await.expect("works");
    let owner = ChunkOwner::part(upload, 1).expect("the number is fine");
    let (chunks, _) = scene.client.chunks_write(&owner, Duration::ZERO).await.expect("works");
    let part = NewPart { etag: "a".into(), chunks, ..NewPart::default() };
    catalog.part_commit(BUCKET, name, upload, 1, part).await.expect("works");
    let complete = async || {
        let parts = [(1, "a".to_owned())];
        let etag = "all".to_owned();
        catalog.upload_complete(BUCKET, name, upload, &parts, etag, None, Condition::None).await
    };
    let node = &scene.nodes()[0];
    node.kill();
    let torn = VolumeKey { shelf: node.shelf_id(), volume: node.tear().await.expect("there is one") };
    node.start().await;

    sleep(61 * SECOND).await;
    // It stops after it has said that it begins
    scene.store.fail_write(2, WriteFault::Away);
    _ = complete().await.expect_err("the store is away");
    scene.store.set_away(false);
    // The volume is old, and the upload isn't
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 50).await;
    let is_there = async || {
        let volumes = node.volumes().await.expect("it runs");
        volumes.iter().any(|volume| volume.key == torn)
    };
    assert!(is_there().await, "it may still be used");
    complete().await.expect("goes on");
    rounds(&compactor, 200).await;
    assert!(!is_there().await, "its copies are in other volumes now");
    let object = scene.client.object_get(name).await.expect("it is complete");
    for (_, chunk) in scene.client.chunks(name, &object).await.expect("its part is there") {
        assert_eq!(chunk.offsets.len(), 3);
        for offset in chunk.offsets {
            scene.client.nodes.chunk_read(offset, chunk.crc32c).await.expect("the copy is good");
        }
    }
}
