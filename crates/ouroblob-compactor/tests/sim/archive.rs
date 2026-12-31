//! Old data goes into an archive, and nothing is lost by it, whatever happens to the archive or
//! the compactor.

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::ops::Deref;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use ouroblob_archive::BucketOptions;
use ouroblob_catalog::Archives;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::ArchiveOptions;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_test_bucket::TestBucket;

use crate::group::rounds;
use crate::scene::SECOND;
use crate::scene::Scene;
use crate::scene::SimCompactor;
use crate::scene::long;
use crate::scene::options;

const PREFIX: &str = "cold/";
/// How old an object is that goes into the archive.
const AFTER: Duration = Duration::from_secs(90);
/// About how large the volumes of the archive are.
const VOLUME: u64 = 64 << 10;

/// Nodes, and a server for the archive.
struct Rig {
    scene: Rc<Scene>,
    server: TestBucket,
}

impl Deref for Rig {
    type Target = Rc<Scene>;

    fn deref(&self) -> &Rc<Scene> {
        &self.scene
    }
}

fn archive_options(server: &TestBucket) -> ArchiveOptions {
    let mut bucket = BucketOptions::new(format!("http://{}", server.address()), "archive", "key", "secret");
    bucket.patience = 2 * SECOND;
    bucket.within = 15 * SECOND;
    let after = Some(AFTER);
    let (prefix, keep, watch) = (PREFIX.to_owned(), Duration::ZERO, 4 * SECOND);
    ArchiveOptions { bucket, prefix, after, volume: VOLUME, keep, watch, wait: 6 * watch }
}

impl Rig {
    async fn new(nodes: u64) -> Self {
        let scene = Scene::new(nodes).await;
        let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
        scene.client.archive.replace(Some(server.clone()));
        Self { scene, server }
    }

    /// Makes a compactor in a process of its own that uses the archive.
    async fn archiver(&self, options: CompactorOptions, faults: f64) -> (MemoryMeta, SimCompactor) {
        let (session, compactor) = self.scene.compactor(options, faults);
        let compactor = compactor.with_archive(archive_options(&self.server)).await;
        (session, compactor.expect("the options are right"))
    }

    /// Writes objects, which are old when it returns.
    async fn old_objects(&self, count: u32) {
        for index in 0..count {
            self.put(&format!("{index}"), Duration::ZERO).await;
        }
        self.upload("upload").await;
        self.abort_uploads().await;
        for node in self.nodes() {
            node.close().await;
        }
        sleep(AFTER + SECOND).await;
    }

    /// Returns the names of the volumes that the archive has.
    fn volumes(&self) -> Vec<String> {
        let is_volume = |name: &String| !name.ends_with("/owner") && !name.ends_with("/shared");
        self.server.names().into_iter().filter(is_volume).collect()
    }

    /// Returns which of them the catalog lists, with how many bytes of data are used there, and
    /// how many are still on nodes.
    async fn listed(&self) -> (BTreeMap<String, u64>, u64) {
        let (mut names, mut left) = (BTreeMap::new(), 0);
        for name in (0..100).map(|index| index.to_string()).chain(["upload".to_owned()]) {
            let Some(object) = self.client.object_get(&name).await else { continue };
            for (_, chunk) in self.client.chunks(&name, &object).await.expect("nobody deletes it") {
                match self.client.archived_name(chunk.offsets[0]).await {
                    Some(name) => *names.entry(name).or_default() += chunk.length,
                    None => left += chunk.length,
                }
            }
        }
        (names, left)
    }

    /// Checks that all volumes of the archive are used, and nothing else is there.
    async fn check_volumes(&self) {
        let listed: Vec<_> = self.listed().await.0.into_keys().collect();
        assert_eq!(listed, self.volumes());
    }
}

/// Lets it work on the archive and on the nodes for so many seconds.
async fn work(compactor: &SimCompactor, seconds: u32) {
    for _ in 0..seconds / 10 {
        while compactor.archive_round().await.expect("works") {}
        rounds(compactor, 5).await;
        sleep(5 * SECOND).await;
    }
}

async fn moves() {
    let rig = Rig::new(4).await;
    rig.old_objects(40).await;
    rig.put("young", Duration::ZERO).await;
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    compactor.round().await.expect("works");
    compactor.archive_round().await.expect("works");
    rig.check_volumes().await;
    let (listed, left) = rig.listed().await;
    assert!(listed.values().sum::<u64>() > left, "{listed:?} and {left}");
    let young = rig.chunks("young").await;
    assert!(young.iter().all(|(_, chunk)| chunk.offsets.len() == 3), "it is young");
    rig.check(3).await;

    // The nodes keep only what fills no volume, and what is young
    work(&compactor, 300).await;
    let mut left = 0;
    for node in rig.nodes() {
        left += node.volumes().await.expect("it runs").len();
    }
    assert!(left <= 12, "{left} volumes are left on nodes");
    rig.check(3).await;
}

#[test]
fn test_old_objects_move_into_the_archive_and_leave_the_nodes() {
    long("moves", moves);
}

async fn frees() {
    let rig = Rig::new(4).await;
    rig.old_objects(60).await;
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    work(&compactor, 60).await;
    assert!(rig.volumes().len() > 3);
    // A little is left of each, which goes together
    for index in (0..60).filter(|index| index % 5 != 0) {
        rig.delete(&format!("{index}")).await;
    }
    work(&compactor, 600).await;
    rig.check(3).await;
    rig.check_volumes().await;
    // What volumes with little use have would not fill another one
    let (listed, _) = rig.listed().await;
    let length = |name: &str| rig.server.get(name).expect("it is there").len() as u64;
    let sparse = listed.iter().filter(|(name, used)| **used * 5 < length(name) * 2);
    assert!(sparse.map(|(_, used)| used).sum::<u64>() < VOLUME, "{listed:?}");

    for index in 0..60 {
        rig.delete(&format!("{index}")).await;
    }
    rig.delete("upload").await;
    work(&compactor, 300).await;
    assert_eq!(rig.volumes(), [""; 0]);
    let catalog = MemoryCatalog::new(rig.store.connect());
    let archive = catalog.archive_list().await.expect("works").remove(0);
    assert_eq!(catalog.archived_list(archive.shelf).await.expect("works"), []);
}

#[test]
fn test_the_space_of_deleted_objects_in_the_archive_is_freed() {
    long("frees", frees);
}

async fn keeps() {
    let rig = Rig::new(4).await;
    rig.old_objects(40).await;
    let (_, compactor) = rig.scene.compactor(options(), 0.0);
    let archive = ArchiveOptions { keep: 1000 * SECOND, ..archive_options(&rig.server) };
    let compactor = compactor.with_archive(archive).await.expect("the options are right");
    work(&compactor, 60).await;
    let before = rig.volumes();
    for index in 0..40 {
        rig.delete(&format!("{index}")).await;
    }
    rig.delete("upload").await;
    work(&compactor, 900).await;
    assert_eq!(rig.volumes(), before);
    work(&compactor, 400).await;
    assert_eq!(rig.volumes(), [""; 0]);
}

#[test]
fn test_volumes_that_nobody_uses_stay_as_long_as_they_should() {
    long("keeps", keeps);
}

#[compio_sim::test]
async fn test_nothing_is_archived_before_the_whole_cluster_knows_it() {
    let rig = Rig::new(4).await;
    rig.old_objects(40).await;
    rig.store.connect().config_set(CLUSTER_FORMAT, 1).await.expect("the store works");
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    compactor.round().await.expect("works");
    compactor.archive_round().await.expect("works");
    assert!(rig.server.names().is_empty());
    let archives = MemoryCatalog::new(rig.store.connect()).archive_list().await.expect("works");
    assert_eq!(archives, []);
}

async fn from_groups() {
    let (scene, compactor) = crate::group::grouped(60).await;
    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    scene.client.archive.replace(Some(server.clone()));
    let before = crate::group::groups(&scene).await.len();
    assert!(before > 4);
    drop(compactor);
    let rig = Rig { scene, server };
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    let mut made = 0;
    for _ in 0..60 {
        while compactor.archive_round().await.expect("works") {}
        made += rounds(&compactor, 5).await.iter().map(|numbers| numbers.groups_made).sum::<u64>();
        sleep(5 * SECOND).await;
    }
    // They become empty, and nobody writes them anew again and again meanwhile
    assert!(made <= 1, "{made} groups were made");
    // What fills no volume of the archive stays
    let (after, (_, left)) = (crate::group::groups(&rig.scene).await.len(), rig.listed().await);
    assert!(after < before && left < VOLUME, "{after} of {before} groups, and {left} bytes");
    rig.check(3).await;
}

#[test]
fn test_groups_whose_chunks_go_into_the_archive_are_not_made_anew() {
    long("from_groups", from_groups);
}
