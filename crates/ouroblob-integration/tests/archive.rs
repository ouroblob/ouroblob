//! Clients that read objects from an archive, while it fails.
#![cfg(compio_sim)]

use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob::objects::ArchiveError;
use ouroblob::objects::BucketOptions;
use ouroblob::objects::Client;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::ArchiveScene;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_test_bucket::Fault;

/// That of the archive in the scene.
const PREFIX: &str = "cold/";

/// Objects that are only in an archive: the nodes are gone.
async fn archived() -> (ObjectScene, ArchiveScene) {
    let mut scene = ObjectScene::start(3, 3).await;
    for index in 0..8 {
        let content = if index == 0 { Content::large(3) } else { Content::small() };
        scene.write(content).await.expect("the nodes work");
    }
    let archive = ArchiveScene::start(&scene).await;
    archive.connect(&mut scene).await;
    archive.move_all(&scene).await;
    for node in &scene.nodes {
        node.kill();
        node.end_session();
    }
    (scene, archive)
}

/// Returns the name of an object with several chunks.
fn large(scene: &ObjectScene) -> String {
    let written = scene.written.borrow();
    let found = written.iter().max_by_key(|(_, content)| content.size);
    found.map(|(name, _)| name.clone()).expect("the first one is large")
}

#[compio_sim::test]
async fn test_objects_are_read_from_an_archive() {
    let (scene, archive) = archived().await;
    for _ in 0..5 {
        scene.check().await;
    }
    assert!(!archive.server.take_asked().is_empty());
}

#[compio_sim::test]
async fn test_no_answer_is_taken_for_another_one() {
    let (scene, archive) = archived().await;
    archive.server.fail(|_| match below(20) {
        0 => Fault::Refuse(503, "SlowDown"),
        1 => Fault::Refuse(404, "NoSuchKey"),
        2 => Fault::Drop,
        3 => Fault::Lose,
        4 => Fault::Late(Duration::from_millis(below(8000))),
        5 => Fault::Silent,
        6 => Fault::Twice,
        7 => Fault::Cut,
        8 => Fault::Damage,
        _ => Fault::None,
    });
    for _ in 0..30 {
        // What it reads is right, or it says that it can't
        match scene.read_any().await {
            Ok(()) | Err(Error::Archive(_)) => {}
            Err(error) => panic!("{error:?}"),
        }
    }
    archive.server.fail(|_| Fault::None);
    // If there was no answer for long, it is only tried again after that
    sleep(Duration::from_secs(6)).await;
    scene.check().await;
}

#[compio_sim::test]
async fn test_a_read_fails_while_the_archive_is_away() {
    let (scene, archive) = archived().await;
    scene.check().await;
    let name = {
        let written = scene.written.borrow();
        let found = written.iter().find(|(_, content)| content.size > 0);
        found.map(|(name, _)| name.clone()).expect("the first one is large")
    };
    net::partition(Group::outside(), archive.machine);
    let read = timeout(Duration::from_secs(200), scene.read(&name)).await.expect("it ends");
    assert!(matches!(read, Err(Error::Archive(ArchiveError::Unavailable(_)))), "{read:?}");
    net::heal_all();
    // Until it is tried again
    sleep(Duration::from_secs(6)).await;
    scene.check().await;
}

#[compio_sim::test]
async fn test_without_a_key_a_read_says_so() {
    let (mut scene, _archive) = archived().await;
    let meta = scene.store.connect();
    scene.client = Client::new(MemoryCatalog::new(meta.clone()), meta, "a");
    let written: Vec<_> =
        scene.written.borrow().iter().map(|(name, content)| (name.clone(), content.size)).collect();
    for (name, size) in written {
        match scene.read(&name).await {
            Ok(()) => assert_eq!(size, 0),
            Err(error) => assert!(matches!(error, Error::Archive(ArchiveError::Options(_))), "{error:?}"),
        }
    }
}

#[compio_sim::test]
async fn test_chunks_that_move_while_they_are_read() {
    let (scene, archive) = archived().await;
    for _ in 0..3 {
        let old = archive.server.names();
        let read = async {
            for _ in 0..20 {
                scene.read_any().await.expect("it is in one of the two");
            }
        };
        let change = async {
            sleep(Duration::from_millis(below(50))).await;
            archive.move_all(&scene).await;
            // A reader finds the new place also if it knows only the old one
            if chance(0.5) {
                sleep(Duration::from_millis(below(50))).await;
            }
            old.iter().for_each(|name| archive.server.set(name, None));
        };
        futures_util::future::join(read, change).await;
        scene.check().await;
    }
}

/// The key of one archive is not sent to another one, which may belong to somebody else.
#[compio_sim::test]
async fn test_a_key_is_only_for_its_own_archive() {
    let (mut scene, archive) = archived().await;
    let name = large(&scene);
    archive.server.take_asked();
    let endpoint = "http://10.9.9.9:9000".to_owned();
    for (options, prefix) in [
        (archive.options.clone(), "another/"),
        (BucketOptions { bucket: "another".to_owned(), ..archive.options.clone() }, PREFIX),
        (BucketOptions { endpoint, ..archive.options.clone() }, PREFIX),
    ] {
        let meta = scene.store.connect();
        let client = Client::new(MemoryCatalog::new(meta.clone()), meta, "a");
        scene.client = client.with_archive(options, prefix).await.expect("the options are right");
        let error = scene.read(&name).await.expect_err("there is no key for it");
        assert!(matches!(error, Error::Archive(ArchiveError::Options(_))), "{error:?}");
    }
    assert_eq!(archive.server.take_asked(), []);
}

#[compio_sim::test]
async fn test_what_the_archive_refuses_is_not_asked_for_again_and_again() {
    let (scene, archive) = archived().await;
    let name = large(&scene);
    archive.server.take_asked();
    archive.server.fail(|_| Fault::Refuse(403, "AccessDenied"));
    let error = scene.read(&name).await.expect_err("it is refused");
    assert!(matches!(error, Error::Archive(ArchiveError::Refused { status: 403, .. })), "{error:?}");
    // A reader looks for several chunks at the same time, and each once
    let asked = archive.server.take_asked().len();
    assert!((1..=6).contains(&asked), "{asked}");
}

#[compio_sim::test]
async fn test_an_object_whose_volume_was_deleted_with_it_is_gone() {
    let (scene, archive) = archived().await;
    let name = large(&scene);
    let reader = scene.client.object_reader(BUCKET, &name, ReaderOptions::default()).await;
    let mut reader = reader.expect("the catalog knows it");
    scene.client.object_delete(BUCKET, &name, None).await.expect("deletes it");
    archive.server.names().iter().for_each(|name| archive.server.set(name, None));
    let start = Instant::now();
    let error = loop {
        match reader.read().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("nothing is there"),
            Err(error) => break error,
        }
    };
    assert!(matches!(error, Error::Gone), "{error:?}");
    assert!(start.elapsed() < Duration::from_secs(40), "{:?}", start.elapsed());
}

/// How long a read takes at most while the archive is away, if the object is deleted meanwhile
/// or the store of the cluster fails as well.
#[compio_sim::test]
async fn test_an_object_that_is_deleted_while_the_archive_is_away() {
    let (scene, archive) = archived().await;
    let name = {
        let written = scene.written.borrow();
        let found = written.iter().find(|(_, content)| content.size > 0);
        found.map(|(name, _)| name.clone()).expect("the first one is large")
    };
    net::partition(Group::outside(), archive.machine);
    let one = std::time::Instant::now();
    let _ = scene.read(&name).await;
    let one = one.elapsed();
    let mut reader = scene
        .client
        .object_reader(ouroblob_integration::BUCKET, &name, ouroblob::objects::ReaderOptions::default())
        .await
        .expect("the catalog knows it");
    scene
        .client
        .object_delete(ouroblob_integration::BUCKET, &name, Default::default())
        .await
        .expect("deletes it");
    let start = std::time::Instant::now();
    let error = loop {
        match reader.read().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("the archive is away"),
            Err(error) => break error,
        }
    };
    let took = start.elapsed();
    assert!(took < one * 2, "{took:?} instead of {one:?}: {error:?}");
}
