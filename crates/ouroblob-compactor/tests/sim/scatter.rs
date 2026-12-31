//! Chunks that leave a group are never in more danger than before.

use std::num::NonZeroU32;
use std::rc::Rc;

use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Contents;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;

use crate::client::BUCKET;
use crate::group::groups;
use crate::losses::grouped_in;
use crate::node::Node;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;

const OBJECTS: u32 = 40;

/// Lets nodes have no room, or room again.
async fn set_room(nodes: &[Node], bytes: u64) {
    for node in nodes {
        node.kill();
        node.free_bytes.set(bytes);
        node.start().await;
    }
}

async fn lose(scene: &Scene, index: usize) {
    scene.nodes()[index].kill();
    scene.nodes()[index].end_session();
}

/// Returns the fewest copies of all chunks in no group, if there is one, for those of
/// objects and those of parts.
async fn fewest_copies(scene: &Scene) -> (Option<usize>, Option<usize>) {
    let (mut objects, mut parts) = (None::<usize>, None::<usize>);
    for index in 0..=OBJECTS {
        let name = index.to_string();
        let object = scene.client.object_get(&name).await.expect("it is there");
        let is_object = matches!(object.contents, Contents::Chunks(_));
        for (_, chunk) in scene.client.chunks(&name, &object).await.expect("they are there") {
            if !scene.is_grouped(chunk.offsets[0]).await {
                let fewest = if is_object { &mut objects } else { &mut parts };
                *fewest = Some(fewest.unwrap_or(usize::MAX).min(chunk.offsets.len()));
            }
        }
    }
    (objects, parts)
}

/// Runs rounds for so many seconds, and checks after each one that there are this many
/// copies of all that is in no group.
async fn check_rounds(scene: &Scene, compactor: &SimCompactor, seconds: u32, least: (usize, usize)) {
    for _ in 0..seconds / 5 {
        compactor.round().await.expect("works");
        let (objects, parts) = fewest_copies(scene).await;
        assert!(objects.is_none_or(|copies| copies >= least.0), "{objects:?}");
        assert!(parts.is_none_or(|copies| copies >= least.1), "{parts:?}");
        sleep(5 * SECOND).await;
    }
}

/// Returns a scene with an upload, and all in groups.
async fn grouped(scene: Rc<Scene>) -> (Rc<Scene>, SimCompactor, Vec<GroupRecord>) {
    scene.upload(&OBJECTS.to_string()).await;
    scene.abort_uploads().await;
    let (scene, compactor) = grouped_in(scene, OBJECTS).await;
    let made = groups(&scene).await;
    (scene, compactor, made)
}

#[compio_sim::test]
async fn test_a_chunk_gets_as_many_copies_as_its_bucket_should_have() {
    let scene = Scene::new(6).await;
    let config = scene.store.connect();
    let set = async |replicas| {
        let replicas = NonZeroU32::new(replicas).expect("not zero");
        config.config_set(BUCKET_REPLICAS, replicas).await.expect("the store works");
    };
    set(4).await;
    scene.client.catalog.bucket_delete(BUCKET).await.expect("it is empty");
    scene.client.catalog.bucket_create(BUCKET).await.expect("works");
    // Only for new buckets
    set(1).await;
    let (scene, compactor, _) = grouped(scene).await;
    lose(&scene, 0).await;
    lose(&scene, 1).await;
    check_rounds(&scene, &compactor, 300, (4, 3)).await;
    assert!(groups(&scene).await.is_empty());
    scene.check(4).await;
}

#[compio_sim::test]
async fn test_a_whole_group_stays_if_there_is_no_room_for_enough_copies() {
    let (scene, compactor, before) = grouped(Scene::new(8).await).await;
    scene.store.connect().config_set(GROUP_PARITY, 0).await.expect("the store works");
    set_room(&scene.nodes()[2..], 0).await;
    let volume = before[0].data[0];
    let node = scene.nodes().iter().find(|node| node.shelf_id() == volume.shelf).expect("there is one");
    node.rot(volume.volume).await;
    // Finds the damage when it reads all
    let (_, checking) = scene.compactor(crate::check::checking(), 0.0);
    // Two copies would survive one loss, and the group survives two
    check_rounds(&scene, &checking, 600, (3, 3)).await;
    assert_eq!(groups(&scene).await, before);

    set_room(&scene.nodes()[2..], 1 << 40).await;
    check_rounds(&scene, &checking, 1500, (3, 3)).await;
    assert!(!groups(&scene).await.contains(&before[0]), "it is still damaged");
    scene.check(3).await;
    drop(compactor);
}

#[compio_sim::test]
async fn test_a_group_that_can_lose_more_gets_more_copies() {
    let scene = Scene::new(7).await;
    scene.store.connect().config_set(GROUP_PARITY, 3).await.expect("the store works");
    let (scene, compactor, before) = grouped(scene).await;
    assert!(before.iter().all(|group| group.parity.len() == 3));
    lose(&scene, 0).await;
    set_room(&scene.nodes()[3..], 0).await;
    // Room for two copies, but two more volumes can be lost
    check_rounds(&scene, &compactor, 300, (3, 3)).await;
    assert_eq!(groups(&scene).await, before);
    // Two more are lost, so two copies are better than what is left
    lose(&scene, 5).await;
    lose(&scene, 6).await;
    check_rounds(&scene, &compactor, 900, (2, 2)).await;
    assert!(groups(&scene).await.is_empty());
    for index in 0..=OBJECTS {
        scene.read_once(&index.to_string(), SECOND).await;
    }
}
