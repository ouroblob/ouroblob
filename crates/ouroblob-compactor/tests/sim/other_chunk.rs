//! What the catalog lists may have another chunk at one of its places. That is never
//! copied.

use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::NewObject;
use ouroblob_compactor::Nodes;
use ouroblob_types::Offset;

use crate::client::BUCKET;
use crate::group::grouped;
use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::options;

/// Writes objects whose first copy is wrong, and returns their names and etags.
async fn wrong_objects(scene: &Scene, count: u32) -> Vec<(String, String)> {
    let mut objects = Vec::new();
    for index in 0..count {
        let name = format!("wrong{index}");
        let etag = scene.client.object_put_wrong(&name).await;
        objects.push((name, etag));
    }
    objects
}

/// The only chunk of an object, and where it is.
async fn offsets(scene: &Scene, name: &str) -> Vec<Offset> {
    let object = scene.client.object_get(name).await.expect("it is there");
    let Contents::Chunks(chunks) = object.contents else { panic!("it has no parts") };
    chunks[0].offsets.clone()
}

async fn all_offsets(scene: &Scene, objects: &[(String, String)]) -> Vec<Vec<Offset>> {
    let mut all = Vec::new();
    for (name, _) in objects {
        all.push(offsets(scene, name).await);
    }
    all
}

/// Checks the copies that were made since they were `before`.
async fn check_new(scene: &Scene, name: &str, etag: &str, before: &[Offset]) -> usize {
    let mut new = offsets(scene, name).await;
    new.retain(|offset| !before.contains(offset));
    for offset in &new {
        let crc = u32::from_str_radix(etag, 16).expect("it is a CRC");
        let read = scene.client.nodes.chunk_read(*offset, crc).await;
        read.unwrap_or_else(|error| panic!("{name} at {offset}: {error}"));
    }
    new.len()
}

#[compio_sim::test]
async fn test_a_wrong_copy_is_not_copied_again() {
    let scene = Scene::new(5).await;
    let objects = wrong_objects(&scene, 10).await;
    let before = all_offsets(&scene, &objects).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    compactor.round().await.expect("works");
    scene.nodes()[0].kill();
    scene.nodes()[0].end_session();
    rounds(&compactor, 100).await;
    let mut made = 0;
    for ((name, etag), before) in objects.iter().zip(&before) {
        made += check_new(&scene, name, etag, before).await;
    }
    assert!(made > 0);
}

#[compio_sim::test]
async fn test_a_wrong_copy_goes_into_no_group() {
    let scene = Scene::new(8).await;
    let objects = wrong_objects(&scene, 80).await;
    let before = all_offsets(&scene, &objects).await;
    for node in scene.nodes() {
        node.close().await;
    }
    sleep(61 * SECOND).await;
    let (_, compactor) = scene.compactor(options(), 0.0);
    rounds(&compactor, 150).await;
    let mut in_groups = 0;
    for ((name, etag), before) in objects.iter().zip(&before) {
        in_groups += check_new(&scene, name, etag, before).await;
    }
    // The rest is too little for another one
    assert!(in_groups > 0);
}

#[compio_sim::test]
async fn test_another_chunk_is_not_restored() {
    let (scene, compactor) = grouped(40).await;
    let object = scene.client.object_get("0").await.expect("it is there");
    let Contents::Chunks(mut chunks) = object.contents else { panic!("it has no parts") };
    for chunk in &mut chunks {
        chunk.crc32c ^= 1;
    }
    let new = NewObject { size: object.size, chunks: chunks.clone(), ..NewObject::default() };
    scene.client.catalog.object_commit(BUCKET, "0", new, Condition::None).await.expect("works");
    let shelf = chunks[0].offsets[0].shelf;
    let lost = scene.nodes().iter().find(|node| node.shelf_id() == shelf).expect("there is one");
    lost.kill();
    lost.end_session();
    let numbers = rounds(&compactor, 200).await;
    assert!(numbers.iter().any(|numbers| numbers.problems > 0));
    let object = scene.client.object_get("0").await.expect("it is there");
    let Contents::Chunks(now) = object.contents else { panic!("it has no parts") };
    assert_eq!(now[0].offsets, chunks[0].offsets);
}
