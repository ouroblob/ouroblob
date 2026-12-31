//! Old data goes into an archive, and nothing is lost by it, whatever happens to the archive or
//! the compactor.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::ops::Deref;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob_archive::BucketOptions;
use ouroblob_catalog::Archives;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::ArchiveOptions;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_test_bucket::Fault;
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

    /// Makes one that moves nothing, and only frees space in the archive.
    async fn cleaner(&self) -> SimCompactor {
        let options = ArchiveOptions { after: None, ..archive_options(&self.server) };
        let compactor = self.scene.compactor(crate::scene::options(), 0.0).1.with_archive(options).await;
        compactor.expect("the options are right")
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

/// A server that fails in all ways, but works most of the time.
fn trouble() -> Fault {
    match below(60) {
        0 => Fault::Refuse(503, "SlowDown"),
        1 => Fault::Drop,
        2 => Fault::Lose,
        3 => Fault::Late(Duration::from_millis(below(6000))),
        4 => Fault::Silent,
        5 => Fault::Twice,
        6 => Fault::Cut,
        7 => Fault::Damage,
        8 => Fault::Refuse(404, "NoSuchKey"),
        _ => Fault::None,
    }
}

/// Runs compactors that use the archive one after the other, sometimes two at once. Each is
/// killed at any moment, and can't reach the store at times.
fn spawn_archivers(rig: &Rc<Rig>, faults: f64) -> Vec<JoinHandle<()>> {
    let run = |rig: Rc<Rig>| async move {
        loop {
            let (session, compactor) = rig.archiver(options(), faults).await;
            let life = SECOND.mul_f64(compio_sim::rand::f64() * if chance(0.3) { 20.0 } else { 300.0 });
            let away = async {
                loop {
                    sleep(SECOND * below(100) as u32).await;
                    session.set_away(true);
                    sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
                    session.set_away(false);
                }
            };
            let work = async { _ = select(pin!(compactor.run()), pin!(away)).await };
            _ = compio::time::timeout(life, work).await;
            session.end_session();
            sleep(SECOND * below(5) as u32).await;
        }
    };
    (0..2).map(|_| spawn(run(rig.clone()))).collect()
}

async fn faults() {
    let rig = Rc::new(Rig::new(4).await);
    rig.server.fail(|_| trouble());
    let tasks = spawn_archivers(&rig, 0.01);
    let names: Vec<_> = (0..6).map(|index| format!("{index}")).collect();
    let mut readers: Vec<_> = Vec::new();
    for name in &names {
        let (rig, name) = (rig.clone(), name.clone());
        readers.push(spawn(async move { rig.read(&name).await }));
    }
    rig.old_objects(30).await;
    join_all(names.iter().map(|name| rig.write(name, 12))).await;
    sleep(600 * SECOND).await;
    drop((tasks, readers));
    rig.server.fail(|_| Fault::None);
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    sleep(10 * SECOND).await;
    work(&compactor, 600).await;
    rig.check(3).await;
    rig.check_volumes().await;
    assert_eq!(rig.server.uploads(), 0);
}

#[test]
fn test_nothing_is_lost_while_everything_fails() {
    long("faults", faults);
}

/// Stands still for a while when it is polled for the nth time, as a process that gets no time.
struct Paused<F> {
    work: Pin<Box<F>>,
    polls: Rc<Cell<Option<u64>>>,
    length: Duration,
    pause: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl<F: Future> Future for Paused<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let polls = self.polls.get();
        self.polls.set(polls.and_then(|polls| polls.checked_sub(1)));
        if polls == Some(0) {
            self.pause = Some(Box::pin(sleep(self.length)));
        }
        if let Some(pause) = &mut self.pause {
            ready!(pause.as_mut().poll(cx));
            self.pause = None;
        }
        self.work.as_mut().poll(cx)
    }
}

/// One compactor stands still at any point of its work, for so long that all it has written
/// would be deleted, while another one goes on.
async fn pauses() {
    let rig = Rig::new(4).await;
    let (_, second) = rig.archiver(options(), 0.0).await;
    let cleaner = rig.cleaner().await;
    for turn in 0..6 {
        for index in 0..25 {
            rig.put(&format!("{index}"), Duration::ZERO).await;
        }
        for node in rig.nodes() {
            node.close().await;
        }
        sleep(AFTER + SECOND).await;
        let (_, first) = rig.archiver(options(), 0.0).await;
        first.round().await.expect("works");
        let (polls, length) = (Rc::new(Cell::new(Some(below(2500)))), SECOND * (20 + below(400) as u32));
        let paused = Paused { work: Box::pin(first.archive_round()), polls, length, pause: None };
        let other = if chance(0.5) { &second } else { &cleaner };
        let others = async {
            // It begins at some time of the pause
            sleep(SECOND * below(60) as u32).await;
            for _ in 0..50 {
                // Whoever has stood still takes it back when it wakes up
                _ = other.archive_round().await;
                rounds(other, 5).await;
                sleep(5 * SECOND).await;
            }
        };
        let (moved, ()) = futures_util::future::join(paused, others).await;
        // It may have been too late
        drop(moved);
        rig.check(3).await;
        work(&second, 200).await;
        rig.check(3).await;
        assert!(!rig.listed().await.0.is_empty(), "nothing goes into the archive in turn {turn}");
    }
}

#[test]
fn test_a_compactor_that_stands_still_loses_nothing() {
    long("pauses", pauses);
}

/// The worst moment: all is written and checked, and the records are not changed yet.
async fn pauses_before_changes() {
    let rig = Rig::new(4).await;
    rig.old_objects(40).await;
    let (_, first) = rig.archiver(options(), 0.0).await;
    let (polls, was_read) = (Rc::new(Cell::new(None)), Cell::new(false));
    let stop = polls.clone();
    rig.server.fail(move |asked| {
        if asked.method == "GET" {
            // Lists have no name
            let (is_owner, is_list) = (asked.name.ends_with("/owner"), asked.name.is_empty());
            if was_read.replace(!is_owner && !is_list) && is_owner {
                stop.set(Some(0));
            }
        }
        Fault::None
    });
    let paused = Paused {
        work: Box::pin(first.archive_round()),
        polls: polls.clone(),
        length: 500 * SECOND,
        pause: None,
    };
    let cleaner = rig.cleaner().await;
    let others = async {
        // It takes the archive over during the pause
        sleep(20 * SECOND).await;
        rig.server.fail(|_| Fault::None);
        let written = rig.volumes();
        assert_eq!(written.len(), 1);
        for _ in 0..40 {
            cleaner.archive_round().await.expect("works");
            sleep(10 * SECOND).await;
        }
        assert_eq!(rig.volumes(), [""; 0], "it belongs to nobody");
    };
    let (moved, ()) = futures_util::future::join(paused, others).await;
    rig.check(3).await;
    assert!(moved.is_err(), "it is too late");
}

#[test]
fn test_a_compactor_that_stands_still_before_it_changes_records_loses_nothing() {
    long("pauses_before_changes", pauses_before_changes);
}

async fn away() {
    let rig = Rc::new(Rig::new(5).await);
    rig.old_objects(30).await;
    let (_, compactor) = rig.archiver(options(), 0.0).await;
    let compactor = Rc::new(compactor);
    let running = compactor.clone();
    let task = spawn(async move { running.run().await });
    rig.server.fail(|_| Fault::Silent);
    sleep(30 * SECOND).await;
    // What is lost now is repaired as fast as without an archive
    rig.nodes()[0].kill();
    rig.nodes()[0].end_session();
    sleep(120 * SECOND).await;
    for index in 0..30 {
        for (owner, chunk) in rig.chunks(&format!("{index}")).await {
            let gone =
                chunk.offsets.iter().filter(|offset| offset.shelf == rig.nodes()[0].shelf_id()).count();
            let is_grouped = rig.is_grouped(chunk.offsets[0]).await;
            assert!(is_grouped || (chunk.offsets.len(), gone) == (3, 0), "{owner} {:?}", chunk.offsets);
        }
    }
    rig.server.fail(|_| Fault::None);
    sleep(200 * SECOND).await;
    drop(task);
    assert!(!rig.listed().await.0.is_empty());
    rig.check(3).await;
}

#[test]
fn test_nobody_waits_for_an_archive_that_is_away() {
    long("away", away);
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
