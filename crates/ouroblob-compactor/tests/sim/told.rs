//! What people are told about the copies of all chunks: it must be as it is.

use std::rc::Rc;
use std::time::Duration;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Read;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::Cluster;
use ouroblob_metrics::Page;

use crate::client::BUCKET;
use crate::client::REPLICAS;
use crate::node::Node;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::options;

const OBJECTS: u64 = 30;

/// Some objects, and a compactor that works all the time.
struct Watched {
    scene: Rc<Scene>,
    compactor: Rc<SimCompactor>,
    _work: JoinHandle<()>,
}

impl Watched {
    async fn start(zones: &[&str]) -> Self {
        let scene = Scene::in_zones(zones).await;
        for index in 0..OBJECTS {
            scene.put(&format!("{index}"), Duration::ZERO).await;
        }
        scene.upload("parts").await;
        // Nothing gets into groups, which need no copies
        let options = CompactorOptions { min_age: 24 * 3600 * SECOND, ..options() };
        let compactor = Rc::new(scene.compactor(options, 0.0).1);
        let worker = compactor.clone();
        let work = spawn(async move { worker.run().await });
        Self { scene, compactor, _work: work }
    }

    /// Counts the chunks that have too few copies on nodes that run, those that have none, and
    /// all.
    async fn count(&self) -> (u64, u64, u64) {
        // Those of objects, and of all parts, whether their upload was completed or not
        let catalog = &self.scene.client.catalog;
        let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works").expect("it is there");
        let objects = catalog.object_walk(bucket.id, None, 1000).await.expect("works").found;
        let parts = catalog.part_chunks(None, 1000).await.expect("works");
        let chunks = objects.into_iter().filter_map(|(_, object)| match object.contents {
            Contents::Chunks(chunks) => Some(chunks),
            Contents::Parts { .. } => None,
        });
        let (mut short, mut gone, mut all) = (0, 0, 0);
        for chunk in chunks.chain(parts.into_iter().map(|(.., chunks)| chunks)).flatten() {
            all += 1;
            let is_there = |shelf: u64| self.scene.nodes()[shelf as usize - 1].running().is_ok();
            match chunk.offsets.iter().filter(|offset| is_there(offset.shelf.get())).count() {
                0 => gone += 1,
                REPLICAS.. => {}
                _ => short += 1,
            }
        }
        (short, gone, all)
    }

    /// Waits until the compactor has seen everything, and checks that the store and the metrics
    /// have the right numbers. Returns them.
    async fn check(&self) -> (u64, u64) {
        sleep(200 * SECOND).await;
        let (short, gone, _) = self.count().await;
        let stats = self.scene.store.connect().compactor_stats().await.expect("the store works");
        let stats = stats.expect("it has looked at all");
        assert_eq!((stats.chunks_short, stats.chunks_failed), (short, gone), "in the store");
        assert_eq!(stats.records_unread, 0);
        let mut page = Page::default();
        self.compactor.metrics(&mut page);
        let page = page.into_text();
        for line in [format!("ouroblob_chunks_short {short}"), format!("ouroblob_chunks_not_repaired {gone}")]
        {
            assert!(page.lines().any(|found| found == line), "{line} is not in\n{page}");
        }
        (short, gone)
    }
}

/// Changes how much room some nodes have, as they say when they start again. They close their
/// volumes first: what a crash leaves open doesn't count as a copy.
async fn set_room(nodes: &[Node], bytes: u64) {
    for node in nodes {
        node.close().await;
        node.free_bytes.set(bytes);
        node.kill();
        node.start().await;
    }
}

#[compio_sim::test]
async fn test_chunks_with_too_few_copies_are_counted() {
    let watched = Watched::start(&[""; 4]).await;
    assert_eq!(watched.check().await, (0, 0));
    let (lost, others) = watched.scene.nodes().split_at(1);
    let room = others[0].free_bytes.get();
    set_room(others, 0).await;
    lost[0].lose();
    // Not all chunks had a copy there
    let (short, gone) = watched.check().await;
    let (.., all) = watched.count().await;
    assert!((1..all).contains(&short) && gone == 0, "{short} and {gone} of {all}");

    set_room(others, room).await;
    assert_eq!(watched.check().await, (0, 0));
    watched.scene.check(REPLICAS).await;
}

#[compio_sim::test]
async fn test_chunks_that_nobody_has_are_counted() {
    let watched = Watched::start(&[""; 4]).await;
    let lost = &watched.scene.nodes()[1..];
    lost.iter().for_each(Node::lose);
    let (short, gone) = watched.check().await;
    assert!(short > 0 && gone > 0, "{short} {gone}");
    for node in lost {
        node.start().await;
    }
    assert_eq!(watched.check().await, (0, 0));
    watched.scene.check(REPLICAS).await;
}

/// Copies that had to go into the same zone are enough: they only move later.
#[compio_sim::test]
async fn test_copies_are_counted_when_a_zone_is_lost() {
    let watched = Watched::start(&["a", "a", "b", "b", "c"]).await;
    assert_eq!(watched.check().await, (0, 0));
    let (others, lost) = watched.scene.nodes().split_at(4);
    let room = others[0].free_bytes.get();
    set_room(others, 0).await;
    lost[0].lose();
    let (short, gone) = watched.check().await;
    assert!(short > 0 && gone == 0, "{short} {gone}");
    set_room(others, room).await;
    assert_eq!(watched.check().await, (0, 0));
    watched.scene.check(REPLICAS).await;
    lost[0].start().await;
    assert_eq!(watched.check().await, (0, 0));
}
