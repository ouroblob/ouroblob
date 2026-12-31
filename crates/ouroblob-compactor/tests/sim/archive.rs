//! Old data goes into an archive, and nothing is lost by it, whatever happens to the archive or
//! the compactor.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::ops::Deref;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob_archive::BucketOptions;
use ouroblob_catalog::Archives;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_compactor::ArchiveOptions;
use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::Records;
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

/// Stands still for a while when it is polled for the nth time, as a process that gets no time. But
/// not while a write is on its way to the store, as nobody can notice that one.
struct Paused<F> {
    store: MemoryStore,
    work: Pin<Box<F>>,
    polls: Rc<Cell<Option<u64>>>,
    length: Duration,
    pause: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl<F: Future> Future for Paused<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let polls = self.polls.get();
        if polls == Some(0) && self.store.is_writing() {
            return self.work.as_mut().poll(cx);
        }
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
        let paused = Paused {
            store: rig.store.clone(),
            work: Box::pin(first.archive_round()),
            polls,
            length,
            pause: None,
        };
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
        store: rig.store.clone(),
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

/// Another cluster with the same catalog, as from a backup.
async fn copy(store: &MemoryStore) -> MemoryStore {
    let copy = MemoryStore::new();
    let (from, to) = (store.connect(), copy.connect());
    for record in from.record_scan("", "\u{10ffff}", usize::MAX).await.expect("works") {
        to.record_put(&record.key, record.value.to_vec(), None).await.expect("works");
    }
    copy
}

async fn two_clusters() {
    let rig = Rig::new(4).await;
    rig.old_objects(30).await;
    {
        let (_, compactor) = rig.archiver(options(), 0.0).await;
        work(&compactor, 60).await;
    }
    let shared: BTreeSet<_> = rig.volumes().into_iter().collect();
    let store = copy(&rig.store).await;
    // Both start at the same time, and take it over from the same one
    let (_, here) = rig.archiver(options(), 0.0).await;
    let meta = store.connect();
    let nodes = rig.client.nodes.clone();
    let there =
        ouroblob_compactor::Compactor::new(MemoryCatalog::new(meta.clone()), meta.clone(), nodes, options())
            .expect("the times are right")
            .with_archive(archive_options(&rig.server))
            .await
            .expect("the options are right");
    let both = async |compactor: &SimCompactor| {
        for _ in 0..30 {
            // One of them can find out at any moment that the other one has it
            _ = compactor.archive_round().await;
            sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
        }
    };
    futures_util::future::join(both(&here), both(&there)).await;

    // One has left it, and both write to one of their own now
    let archives = async |store: &MemoryStore| {
        MemoryCatalog::new(store.connect()).archive_list().await.expect("the store works")
    };
    let (mine, theirs) = (archives(&rig.store).await, archives(&store).await);
    let left = [&mine, &theirs].map(|all| all.iter().filter(|archive| archive.is_left).count());
    assert!(left.iter().sum::<usize>() >= 1, "{mine:?} {theirs:?}");
    let own = |all: &[ouroblob_catalog::ArchiveRecord]| {
        all.iter().find(|archive| !archive.is_left).expect("it has one").uuid
    };
    assert_ne!(own(&mine), own(&theirs));
    // Nothing was deleted that both use
    assert!(shared.is_subset(&rig.volumes().into_iter().collect()));
    rig.check(3).await;
}

#[test]
fn test_two_clusters_with_the_same_catalog_do_not_write_to_the_same_archive() {
    long("two_clusters", two_clusters);
}

/// Another cluster is started from a copy of the catalog, takes the archive over, and deletes all
/// its objects. This one still needs what was there before.
async fn copied_catalog() {
    let rig = Rc::new(Rig::new(4).await);
    rig.old_objects(30).await;
    let (_, here) = rig.archiver(options(), 0.0).await;
    work(&here, 60).await;
    let shared: BTreeSet<_> = rig.volumes().into_iter().collect();
    let store = copy(&rig.store).await;
    let running = Rc::new(here);
    let run = || {
        let mine = running.clone();
        spawn(async move { mine.run().await })
    };
    // It is there all the time, or starts a while after the other one has taken over. Then it
    // can't say at first that it needs what is there
    let is_late = chance(0.5);
    let mut task = (!is_late).then(&run);

    let meta = store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let there =
        ouroblob_compactor::Compactor::new(catalog.clone(), meta, rig.client.nodes.clone(), options())
            .expect("the times are right")
            .with_archive(archive_options(&rig.server))
            .await
            .expect("the options are right");
    for name in (0..30).map(|index| index.to_string()).chain(["upload".to_owned()]) {
        catalog.object_delete(crate::client::BUCKET, &name, None).await.expect("the store works");
    }
    let free = async || {
        for _ in 0..60 {
            there.archive_round().await.expect("works");
            sleep(5 * SECOND).await;
        }
    };
    if is_late {
        _ = there.archive_round().await;
        let start = Instant::now();
        rig.server.fail(move |asked| {
            let is_shared = asked.method == "PUT" && asked.name.ends_with("/shared");
            if is_shared && start.elapsed() < 10 * SECOND { Fault::Drop } else { Fault::None }
        });
        task = Some(run());
    }
    free().await;
    assert!(shared.is_subset(&rig.volumes().into_iter().collect()), "this cluster needs them");
    rig.check(3).await;
    assert!(catalog.archive_list().await.expect("works")[0].is_shared);

    // Somebody gives up on this cluster, and says so
    drop(task);
    let mark = rig.server.names().into_iter().find(|name| name.ends_with("/shared"));
    rig.server.set(&mark.expect("it is there"), None);
    free().await;
    assert!(shared.is_disjoint(&rig.volumes().into_iter().collect()), "nobody needs them");
    assert!(!catalog.archive_list().await.expect("works")[0].is_shared);
}

#[test]
fn test_a_cluster_with_a_copied_catalog_deletes_nothing_that_the_other_one_needs() {
    long("copied_catalog", copied_catalog);
}

/// A compactor stands still right before it deletes something. Meanwhile, another cluster takes
/// the archive over and writes volumes there, which are old when the first one goes on.
async fn pauses_before_deletes() {
    let rig = Rig::new(4).await;
    rig.old_objects(60).await;
    let (_, here) = rig.archiver(options(), 0.0).await;
    work(&here, 60).await;
    for index in (0..60).filter(|index| index % 5 != 0) {
        rig.delete(&format!("{index}")).await;
    }
    // These are old when the other one begins. So it always has something to write, although this one
    // may have deleted all else that it knows of the archive by then
    for index in 60..80 {
        rig.put(&format!("{index}"), Duration::ZERO).await;
    }
    let store = copy(&rig.store).await;
    let polls = Rc::new(Cell::new(None));
    let (stop, was_mark) = (polls.clone(), Cell::new(false));
    rig.server.fail(move |asked| {
        // The mark, and right after it whether the archive is shared: then it may delete
        let is_look = asked.name.is_empty() && asked.query.contains("shared");
        if was_mark.replace(asked.name.ends_with("/owner")) && is_look && chance(0.3) {
            stop.set(stop.get().or(Some(below(3))));
        }
        Fault::None
    });
    let rounds = async {
        for _ in 0..12 {
            _ = here.archive_round().await;
            sleep(5 * SECOND).await;
        }
    };
    let paused = Paused {
        store: rig.store.clone(),
        work: Box::pin(rounds),
        polls: polls.clone(),
        length: 600 * SECOND,
        pause: None,
    };
    let others = async {
        sleep(90 * SECOND).await;
        rig.server.fail(|_| Fault::None);
        let before: BTreeSet<_> = rig.volumes().into_iter().collect();
        let meta = store.connect();
        let there = ouroblob_compactor::Compactor::new(
            MemoryCatalog::new(meta.clone()),
            meta,
            rig.client.nodes.clone(),
            options(),
        );
        let there = there.expect("the times are right").with_archive(archive_options(&rig.server)).await;
        let there = there.expect("the options are right");
        for _ in 0..40 {
            _ = there.archive_round().await;
            sleep(5 * SECOND).await;
        }
        rig.volumes().into_iter().filter(|name| !before.contains(name)).collect::<BTreeSet<_>>()
    };
    let ((), theirs) = futures_util::future::join(paused, others).await;
    assert!(!theirs.is_empty(), "the other one has written nothing");
    assert!(theirs.is_subset(&rig.volumes().into_iter().collect()), "they are not those of this cluster");
}

#[test]
fn test_a_compactor_that_stands_still_before_it_deletes_takes_nothing_from_another_cluster() {
    long("pauses_before_deletes", pauses_before_deletes);
}

/// The server does a write of a mark only long after nobody waits for it any more.
async fn late_mark() {
    let rig = Rig::new(4).await;
    rig.old_objects(30).await;
    let (_, first) = rig.archiver(options(), 0.0).await;
    // Each process has a mark of its own, and the first one never hears whether it is there
    let written = Rc::new(Cell::new(0));
    let count = written.clone();
    rig.server.fail(move |asked| {
        if asked.method == "PUT" && asked.name.ends_with("/owner") {
            count.set(count.get() + 1);
            return Fault::Drop;
        }
        Fault::None
    });
    assert!(first.archive_round().await.is_err(), "it has no archive yet");
    assert!(written.get() > 0);
    let archive = MemoryCatalog::new(rig.store.connect()).archive_list().await.expect("works").remove(0);
    let mark = archive.marks[0];
    rig.server.fail(|_| Fault::None);
    let (_, second) = rig.archiver(options(), 0.0).await;
    work(&second, 60).await;
    let name = rig.server.names().into_iter().find(|name| name.ends_with("/owner")).expect("it is there");
    rig.server.set(&name, Some(format!("{mark}\n").into()));

    _ = second.archive_round().await;
    for index in 0..30 {
        rig.delete(&format!("{index}")).await;
    }
    rig.delete("upload").await;
    work(&second, 300).await;
    let archives = MemoryCatalog::new(rig.store.connect()).archive_list().await.expect("works");
    assert!(matches!(&archives[..], [archive] if !archive.is_left), "it is still its own: {archives:?}");
    assert_eq!(rig.volumes(), [""; 0], "it frees space as ever");
}

#[test]
fn test_a_mark_that_comes_late_is_not_taken_for_that_of_another_cluster() {
    long("late_mark", late_mark);
}

/// One cluster has had the archive for long, and writes its mark again, as an older one of its
/// own was there. In that very moment, another one with a copy of the catalog has taken over. If
/// `is_lost`, the first one gets no answer, and the server does its write only after that.
async fn mark_again(is_lost: bool) {
    let rig = Rc::new(Rig::new(4).await);
    let server = rig.server.clone();
    rig.old_objects(30).await;
    {
        let (_, first) = rig.archiver(options(), 0.0).await;
        work(&first, 60).await;
    }
    let is_mark = |name: &String| name.ends_with("/owner");
    let name = rig.server.names().into_iter().find(is_mark).expect("it is there");
    let older = rig.server.get(&name);
    let (_, here) = rig.archiver(options(), 0.0).await;
    work(&here, 60).await;
    let shared: BTreeSet<_> = rig.volumes().into_iter().collect();

    // Nothing is used here any more, and could be deleted in the next round
    let store = copy(&rig.store).await;
    for name in (0..30).map(|index| index.to_string()).chain(["upload".to_owned()]) {
        rig.delete(&name).await;
    }
    here.archive_round().await.expect("works");
    sleep(21 * SECOND).await;
    rig.server.set(&name, older);
    let is_first = Cell::new(true);
    rig.server.fail(move |asked| {
        let is_mark = asked.method == "PUT" && asked.name.ends_with("/owner");
        match is_mark && (is_first.replace(false) || is_lost) {
            true if is_lost => Fault::Drop,
            true => Fault::Late(1500 * SECOND / 1000),
            false => Fault::None,
        }
    });
    let meta = store.connect();
    let catalog = MemoryCatalog::new(meta.clone());
    let there = ouroblob_compactor::Compactor::new(catalog, meta, rig.client.nodes.clone(), options())
        .expect("the times are right")
        .with_archive(archive_options(&rig.server))
        .await
        .expect("the options are right");
    if is_lost {
        assert!(here.archive_round().await.is_err(), "it had an older mark");
        rig.server.fail(|_| Fault::None);
        _ = there.archive_round().await;
        let archives = MemoryCatalog::new(rig.store.connect()).archive_list().await.expect("works");
        let late = archives[0].marks.last().expect("it has some");
        assert_ne!(rig.server.get(&name), Some(format!("{late}\n").into()), "the other one has it");
        rig.server.set(&name, Some(format!("{late}\n").into()));
    } else {
        let take_over = async {
            sleep(SECOND / 2).await;
            _ = there.archive_round().await;
        };
        let (again, ()) = futures_util::future::join(here.archive_round(), take_over).await;
        assert!(again.is_err(), "it had an older mark");
        rig.server.fail(|_| Fault::None);
    }
    // It has just looked who has the archive, so the next look comes only after a while
    let task = spawn(async move {
        sleep(archive_options(&server).watch - SECOND / 10).await;
        there.run().await;
    });
    for _ in 0..60 {
        _ = here.archive_round().await;
        sleep(SECOND).await;
    }
    drop(task);
    assert!(shared.is_subset(&rig.volumes().into_iter().collect()), "the other cluster needs them");
}

#[test]
fn test_whoever_writes_its_mark_again_waits_again() {
    long("mark_again", || mark_again(false));
}

#[test]
fn test_whoever_writes_its_mark_again_without_an_answer_waits_as_well() {
    long("mark_again_lost", || mark_again(true));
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
