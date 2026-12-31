//! Clients that read objects from an archive, while it fails.
#![cfg(compio_sim)]

use std::time::Duration;

use compio::time::sleep;
use compio::time::timeout;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::ArchiveScene;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_sdk::ArchiveError;
use ouroblob_sdk::Client;
use ouroblob_sdk::Error;
use ouroblob_test_bucket::Fault;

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
        .object_reader(ouroblob_integration::BUCKET, &name, ouroblob_sdk::ReaderOptions::default())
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
