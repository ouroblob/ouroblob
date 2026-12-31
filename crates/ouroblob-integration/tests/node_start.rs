//! Nodes that start on simulated disks, and end at any step of it, or go on after
//! an operation has failed. The next start, or the next try, must make every
//! shelf usable, with the same ids and the same data.
#![cfg(compio_sim)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use bytes::Bytes;
use compio_sim::fs::CrashPoint;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskImage;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::fs::TraceEntry;
use compio_sim::fs::power_loss;
use compio_sim::rand::below;
use compio_sim::time::elapsed;
use ouroblob_integration::FaultyMeta;
use ouroblob_integration::node_options;
use ouroblob_integration::plug;
use ouroblob_integration::until_dead;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStatus;
use ouroblob_node::Ctl;
use ouroblob_node::Error;
use ouroblob_node::NodeOptions;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk::Ssd;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

/// The disk that has data comes between two new ones.
const DISKS: [(&str, u128); 3] = [("/ouroblob/disk1", 11), ("/ouroblob/disk2", 7), ("/ouroblob/disk3", 12)];
/// Enough for a node to try a shelf again and to report it: both happen every 10
/// seconds.
const SOON: Duration = Duration::from_secs(25);
/// Enough for a node to do everything that it does from time to time.
const ROUND: Duration = Duration::from_secs(39);
/// What a node does in a round: it reads the states of three shelves, claims itself and them, and
/// lists its claims, three times. It reports all four, measures the shelves once, and reads their
/// states.
const META_OPS: u64 = 31;
/// Those of [`lists`]: it looks for disks three times.
const LISTS: u64 = 3;
const EIO: i32 = 5;

fn options() -> NodeOptions {
    node_options(1)
}

/// A cluster with a single node, and what must never change in it.
struct Cluster {
    store: MemoryStore,
    ids: BTreeMap<Uuid, ShelfId>,
    chunks: Vec<(Offset, Bytes)>,
}

impl Cluster {
    /// Starts with empty disks, of which a node has already used one.
    async fn new() -> Self {
        Disk::current().boot(&DiskImage::default());
        let plug = async |(dir, uuid)| plug(dir, uuid, Ssd).await.expect("the disk works");
        plug(DISKS[1]).await;
        let mut cluster = Self { store: MemoryStore::new(), ids: BTreeMap::new(), chunks: Vec::new() };
        let meta = cluster.connect();
        let ctl = Ctl::start(meta.clone(), options()).await.expect("starts");
        cluster.write(&ctl.shelves()[0]).await;
        cluster.note_ids().await;
        assert_eq!(cluster.ids.len(), 1);
        meta.end_session();
        plug(DISKS[0]).await;
        plug(DISKS[2]).await;
        cluster
    }

    fn connect(&self) -> FaultyMeta {
        FaultyMeta::new(self.store.connect())
    }

    async fn write(&mut self, shelf: &Shelf) {
        let volume = shelf.volume_create().await.expect("creates it");
        let data: Bytes = (0..below(500)).map(|_| below(256) as u8).collect();
        let written = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(&data)).await;
        self.chunks.push((written.expect("writes it"), data));
        volume.close().await.expect("closes it");
    }

    async fn write_to_all(&mut self, ctl: &Ctl<FaultyMeta>) {
        for shelf in ctl.shelves() {
            self.write(&shelf).await;
        }
    }

    /// Looks up the disks. Once the store has given one an id, it is told to all.
    async fn note_ids(&mut self) {
        let meta = self.store.connect();
        for uuid in DISKS.map(|(_, uuid)| Uuid::from_u128(uuid)) {
            let id = meta.shelf_find(uuid).await.expect("the store works").map(|record| record.id);
            let noted = self.ids.get(&uuid).copied();
            assert!(noted.is_none() || noted == id, "{uuid} was {noted:?} and is {id:?}");
            self.ids.extend(id.map(|id| (uuid, id)));
        }
        let different: BTreeSet<_> = self.ids.values().collect();
        assert_eq!(different.len(), self.ids.len(), "two disks have the same id: {:?}", self.ids);
    }

    /// Checks that the node has all shelves, with all data.
    async fn check(&mut self, ctl: &Ctl<FaultyMeta>) {
        assert!(ctl.problems().is_empty(), "{:?}", ctl.problems());
        self.note_ids().await;
        assert!(self.store.node(NodeId::new(1)).is_some(), "the node isn't claimed");
        let shelves = ctl.shelves();
        let uuids: Vec<_> = shelves.iter().map(|shelf| shelf.info().uuid.as_u128()).collect();
        assert_eq!(uuids, DISKS.map(|(_, uuid)| uuid));
        let meta = self.store.connect();
        for shelf in &shelves {
            let info = shelf.info();
            assert_eq!(self.ids[&info.uuid], info.id);
            assert_eq!(self.store.shelf_owner(info.id), Some(NodeId::new(1)));
            let record = meta.shelf_find(info.uuid).await.expect("the store works");
            assert_eq!(record.expect("is registered").state, ShelfState::Active);
        }
        for (offset, data) in &self.chunks {
            let shelf = shelves.iter().find(|shelf| shelf.info().id == offset.shelf).expect("is there");
            let volume = shelf.volume_open(offset.volume).await.expect("the volume is there");
            assert_eq!(volume.read(*offset).await.expect("the chunk is there"), data, "{offset}");
        }
    }

    /// Checks that a node, which began at `since`, has told the cluster how much
    /// space each shelf has, and that all are well but those whose disk has failed
    /// a write: they get nothing new until the process ends.
    fn check_reports(&self, free_bytes: u64, since: Duration) {
        let mut online = 0;
        for (dir, uuid) in DISKS {
            // A crash may have left its first volume, which is synced as the shelf is opened. If
            // it can't even be looked at, the shelf isn't opened, and later it may be fine.
            let files = ["probe", "volumes/1.vol"].map(|file| Disk::current().trace(format!("{dir}/{file}")));
            let counts = |op: &TraceEntry| op.at >= since && op.kind != DiskOp::Stat;
            let failed = files.concat().iter().any(|op| counts(op) && op.result == Some(Err(EIO)));
            let status = if failed { ShelfStatus::Failing } else { ShelfStatus::Online };
            online += u64::from(!failed);
            let shelf = self.ids[&Uuid::from_u128(uuid)];
            let stats = self.store.shelf_stats(shelf).expect("the shelf is reported");
            assert_eq!((stats.status, stats.free_bytes), (status, free_bytes), "{dir}");
        }
        let stats = self.store.node_stats(NodeId::new(1)).expect("the node is reported").ssd;
        assert!(online >= 2, "one failure stopped {} shelves", 3 - online);
        assert_eq!(
            (stats.shelves, u64::from(stats.writable), stats.free_bytes),
            (3, online, online * free_bytes)
        );
    }

    /// Checks that the next process can go on and write, and that its data is
    /// still there after a power cut.
    async fn check_next_starts(&mut self) {
        self.note_ids().await;
        for power_cut in [false, true] {
            let meta = self.connect();
            let ctl = Ctl::start(meta.clone(), options()).await.expect("starts");
            if !power_cut {
                self.write_to_all(&ctl).await;
            }
            self.check(&ctl).await;
            drop(ctl);
            meta.end_session();
            power_loss();
        }
    }
}

/// Lets a node do its work for that time.
async fn run(ctl: &Ctl<FaultyMeta>, time: Duration) {
    let stopped = compio::time::timeout(time, ctl.run()).await;
    assert!(stopped.is_err(), "it stopped: {stopped:?}");
}

/// Starts a node of which one operation fails, and lets it go on.
async fn check_a_failure_in_the_start(fail: impl Fn(&FaultyMeta)) {
    let mut cluster = Cluster::new().await;
    let since = elapsed();
    let meta = cluster.connect();
    fail(&meta);
    let ctl = match Ctl::start(meta.clone(), options()).await {
        Ok(ctl) => ctl,
        // Only the claim of the node is needed for all shelves
        Err(Error::Meta(_)) if meta.ops() == 1 => {
            Ctl::start(meta.clone(), options()).await.expect("fails only once")
        }
        Err(error) => panic!("one shelf stopped the others: {error}"),
    };
    assert!(!meta.is_armed(), "nothing failed");
    // It finds none if it can't look for them
    let (shelves, problems) = (ctl.shelves().len(), ctl.problems());
    assert!(shelves >= 2 || shelves + problems.len() == 0, "it stopped the others: {problems:?}");
    run(&ctl, SOON).await;
    cluster.write_to_all(&ctl).await;
    cluster.check(&ctl).await;
    cluster.check_reports(1 << 40, since);
    drop(ctl);
    meta.end_session();
    power_loss();
    cluster.check_next_starts().await;
}

/// Every operation, before and after it.
fn steps(ops: u64) -> impl Iterator<Item = (u64, CrashPoint)> {
    (1..=ops).flat_map(|n| [CrashPoint::Before, CrashPoint::After].map(|point| (n, point)))
}

#[compio_sim::test]
async fn test_a_disk_is_known_after_a_power_cut() {
    let store = MemoryStore::new();
    plug("/ouroblob/disk1", 7, Ssd).await.expect("the disk works");
    for _ in 0..2 {
        power_loss();
        let meta = store.connect();
        let ctl = Ctl::start(meta.clone(), node_options(1)).await.expect("starts");
        assert_eq!(ctl.shelves().iter().map(|shelf| shelf.info().id.get()).collect::<Vec<_>>(), [1]);
        meta.end_session();
    }
}

#[compio_sim::test]
async fn test_a_process_dies_at_any_operation_on_the_cluster_state() {
    let meta = Cluster::new().await.connect();
    Ctl::start(meta.clone(), options()).await.expect("starts");
    // The node, and seven for each new disk and three for the known one
    assert_eq!(meta.ops(), 18);
    for (n, point) in steps(meta.ops()) {
        let mut cluster = Cluster::new().await;
        let meta = cluster.connect();
        meta.die_at(n, point);
        let started = until_dead(Ctl::start(meta.clone(), options()), || meta.is_dead()).await;
        assert!(started.is_none(), "it survived operation {n}");
        meta.end_session();
        cluster.check_next_starts().await;
    }
}

/// Counts the operations on the disks when nothing fails.
async fn disk_ops_of_a_start() -> u64 {
    let meta = Cluster::new().await.connect();
    let before = Disk::current().ops(&OpFilter::any());
    Ctl::start(meta, options()).await.expect("starts");
    let ops = Disk::current().ops(&OpFilter::any()) - before;
    assert!(ops > 60, "only {ops} operations");
    ops
}

#[compio_sim::test]
async fn test_the_power_is_cut_at_any_operation_on_the_disks() {
    let disk = Disk::current();
    for (n, point) in steps(disk_ops_of_a_start().await) {
        let mut cluster = Cluster::new().await;
        let meta = cluster.connect();
        disk.crash_at(n, point, OpFilter::any());
        let started = until_dead(Ctl::start(meta.clone(), options()), || disk.is_crashed()).await;
        assert!(started.is_none(), "it survived operation {n}");
        disk.restart();
        meta.end_session();
        cluster.check_next_starts().await;
    }
}

#[compio_sim::test]
async fn test_any_operation_on_the_cluster_state_fails() {
    let meta = Cluster::new().await.connect();
    Ctl::start(meta.clone(), options()).await.expect("starts");
    for (n, point) in steps(meta.ops()) {
        check_a_failure_in_the_start(|meta| meta.fail_at(n, point)).await;
    }
}

#[test]
fn test_any_operation_on_the_disks_fails() {
    // There are too many for an hour, the usual limit
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(Duration::from_secs(3 * 60 * 60));
    });
    config.run("test_any_operation_on_the_disks_fails", async || {
        for n in 1..=disk_ops_of_a_start().await {
            check_a_failure_in_the_start(|_| Disk::current().fail_at(n, EIO, OpFilter::any())).await;
        }
    });
}

/// Fails one operation of a node that runs, and lets it go on.
async fn check_a_failure_later(fail: impl Fn(&FaultyMeta)) {
    let mut cluster = Cluster::new().await;
    let since = elapsed();
    let meta = cluster.connect();
    let ctl = Ctl::start(meta.clone(), options()).await.expect("starts");
    fail(&meta);
    run(&ctl, ROUND).await;
    assert!(!meta.is_armed(), "nothing failed");
    let reported = |shelf: &ShelfId| cluster.store.shelf_stats(*shelf).is_some();
    assert!(cluster.ids.values().all(reported), "a shelf is not reported");
    assert!(cluster.store.node_stats(NodeId::new(1)).is_some(), "the node is not reported");
    // The cluster must also hear of what changes after that
    for shelf in ctl.shelves() {
        shelf.set_free_bytes(1 << 39);
    }
    // It is measured after 30 seconds, and added up 10 seconds later
    run(&ctl, Duration::from_secs(45)).await;
    cluster.check(&ctl).await;
    cluster.check_reports(1 << 39, since);
}

/// The operations on the disks of a node that runs which may fail. After an error
/// of a write, which measures too, a disk gets nothing new.
fn lists() -> OpFilter {
    OpFilter::any().kinds([DiskOp::ReadDir])
}

#[compio_sim::test]
async fn test_a_node_that_runs_does_as_much_as_expected() {
    let (disk, meta) = (Disk::current(), Cluster::new().await.connect());
    let ctl = Ctl::start(meta.clone(), options()).await.expect("starts");
    let before = (meta.ops(), disk.ops(&lists()));
    run(&ctl, ROUND).await;
    assert_eq!((meta.ops() - before.0, disk.ops(&lists()) - before.1), (META_OPS, LISTS));
}

#[compio_sim::test]
async fn test_any_operation_of_a_node_that_runs_fails_on_the_cluster_state() {
    for n in 1..=META_OPS {
        check_a_failure_later(|meta| meta.fail_at(n, CrashPoint::Before)).await;
    }
}

/// Apart from the test above, as a simulation takes at most an hour.
#[compio_sim::test]
async fn test_any_answer_of_the_cluster_state_to_a_node_that_runs_gets_lost() {
    for n in 1..=META_OPS {
        check_a_failure_later(|meta| meta.fail_at(n, CrashPoint::After)).await;
    }
}

#[compio_sim::test]
async fn test_any_operation_of_a_node_that_runs_fails_on_the_disks() {
    for n in 1..=LISTS {
        check_a_failure_later(|_| Disk::current().fail_at(n, EIO, lists())).await;
    }
}
