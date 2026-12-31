use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use compio_sim::time::elapsed;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;

use crate::NodeProcess;
use crate::RemoteMeta;
use crate::SceneDisk;
use crate::Synced;
use crate::node::remove_empty;
use crate::node_options;
use crate::plug;
use crate::scene_disk::SETTLE;

pub(crate) const NODE: NodeId = NodeId::new(1);
/// The node that takes shelves.
pub(crate) const OTHER: NodeId = NodeId::new(2);
/// All directories where a disk can be.
const DIRS: [&str; 6] = [
    "/ouroblob/disk1",
    "/ouroblob/disk2",
    "/ouroblob/disk3",
    "/ouroblob/disk4",
    "/ouroblob/disk5",
    "/ouroblob/disk6",
];
pub(crate) const GIB: u64 = 1 << 30;

/// A node with two SSDs and two hard disks that writes all the time, and what has
/// happened to it, which says how it should be.
#[derive(Debug)]
pub struct Scene {
    /// The disks of the node.
    pub disks: [SceneDisk; 4],
    /// The directories without a disk where none was unplugged.
    pub(crate) empty: RefCell<BTreeSet<&'static str>>,
    /// What the node has synced.
    pub synced: Synced,
    pub(crate) store: MemoryStore,
    pub(crate) away: Cell<bool>,
    pub(crate) lossy: Rc<Cell<bool>>,
    /// Another process with the id of the node.
    pub(crate) twin: RefCell<Option<MemoryMeta>>,
    pub(crate) quiet_from: Cell<Duration>,
}

impl Scene {
    /// Starts the node on the machine of the caller, and waits until it has settled.
    pub async fn start() -> (Rc<Self>, NodeProcess) {
        let scene = Rc::new(Self {
            disks: [
                SceneDisk::new("/ouroblob/disk1", Disk::Ssd, 1),
                SceneDisk::new("/ouroblob/disk2", Disk::Ssd, 2),
                SceneDisk::new("/ouroblob/disk3", Disk::Hdd, 3),
                SceneDisk::new("/ouroblob/disk4", Disk::Hdd, 4),
            ],
            empty: RefCell::default(),
            synced: Synced::default(),
            store: MemoryStore::new(),
            away: Cell::default(),
            lossy: Rc::default(),
            twin: RefCell::default(),
            quiet_from: Cell::default(),
        });
        for disk in &scene.disks {
            plug(disk.dir(), disk.number.into(), disk.kind).await.expect("the disk works");
        }
        let options = node_options(NODE.get());
        let (store, lossy) = (scene.store.clone(), scene.lossy.clone());
        let connect = move || {
            let meta = store.connect();
            (meta.clone(), RemoteMeta::new(meta, lossy.clone()))
        };
        let writer = scene.clone();
        let node = NodeProcess::spawn(connect, options, move |ctl| writer.clone().write(ctl));
        scene.disturb();
        // The shelves get their numbers in this order, before anything happens
        sleep(SETTLE).await;
        assert!(scene.check(&node), "something is still going on");
        (scene, node)
    }

    /// Returns whether the store can't be reached.
    pub fn is_away(&self) -> bool {
        self.away.get()
    }

    /// Makes the store fail, or work again.
    pub fn set_away(&self, away: bool) {
        self.away.set(away);
        self.store.set_away(away);
        self.disturb();
    }

    /// Returns whether half of the calls to the store fail.
    pub fn is_lossy(&self) -> bool {
        self.lossy.get()
    }

    /// Makes half of the calls to the store fail, or none.
    pub fn set_lossy(&self, lossy: bool) {
        self.lossy.set(lossy);
        self.disturb();
    }

    /// Lets the store forget the claims of the node.
    pub fn end_session(&self, node: &NodeProcess) {
        node.end_session();
        self.disturb();
    }

    /// Lets another node claim a shelf before this one does.
    pub async fn take(&self, disk: &SceneDisk, node: &NodeProcess) {
        self.check_used(node);
        self.end_session(node);
        let other = self.store.connect();
        self.store.set_away(false);
        ouroblob_meta::Meta::shelf_claim(&other, disk.shelf(), OTHER).await.expect("is free");
        self.store.set_away(self.away.get());
        disk.other.replace(Some(other));
        disk.taken.set(true);
        disk.disturb(Duration::ZERO);
    }

    /// Lets the other node give the shelf back. Returns whether it had it.
    pub fn give_back(&self, disk: &SceneDisk) -> bool {
        let Some(other) = disk.other.take() else { return false };
        other.end_session();
        disk.disturb(Duration::ZERO);
        true
    }

    /// Unplugs a disk, and plugs it in where no other one is. Returns false if that
    /// can't be done now.
    pub async fn move_disk(&self, disk: &SceneDisk) -> bool {
        let (from, to) = (disk.dir(), self.free_dir());
        let used = self.disks.iter().any(|other| other.number != disk.number && other.may_write_at(to));
        if used || disk.is_armed() || disk.covered.get() {
            return false;
        }
        if !disk.is_missing() {
            disk.set_missing(true).await;
        }
        disk.plug_at(to).await;
        self.empty.borrow_mut().remove(to);
        self.empty.borrow_mut().insert(from);
        if chance(0.5) {
            self.toggle(from).await;
        }
        true
    }

    /// Creates a directory without a disk, or removes one.
    pub async fn toggle_empty(&self) {
        self.toggle(self.free_dir()).await;
    }

    async fn toggle(&self, dir: &'static str) {
        // Also before it is done
        self.disturb();
        let done = if self.empty.borrow_mut().remove(dir) {
            // It fails if somebody has written there
            remove_empty(dir).await
        } else {
            self.empty.borrow_mut().insert(dir);
            compio::fs::create_dir(dir).await
        };
        done.expect("the disk works, and the directory is empty");
        compio::fs::File::open("/ouroblob").await.expect("opens it").sync_all().await.expect("syncs it");
        self.disturb();
    }

    /// Returns any directory where no disk belongs, whether it exists or not.
    fn free_dir(&self) -> &'static str {
        let free: Vec<_> =
            DIRS.into_iter().filter(|dir| self.disks.iter().all(|disk| disk.dir() != *dir)).collect();
        free[below(free.len() as u64) as usize]
    }

    /// Lets another process claim the id of the node.
    pub async fn start_twin(&self, node: &NodeProcess) {
        self.end_session(node);
        let twin = self.store.connect();
        self.store.set_away(false);
        ouroblob_meta::Meta::node_claim(&twin, NODE, Default::default()).await.expect("is free");
        self.store.set_away(self.away.get());
        self.twin.replace(Some(twin));
    }

    /// Ends the other process with that id. Returns whether there was one.
    pub fn end_twin(&self) -> bool {
        self.disturb();
        self.twin.take().inspect(MemoryMeta::end_session).is_some()
    }

    /// Starts the node after it was killed.
    pub fn restart(&self, node: &NodeProcess) {
        for disk in &self.disks {
            disk.known.set(false);
            disk.bad.set(false);
            disk.process_since.set(elapsed());
            disk.used_since.set(None);
            disk.taken.set(disk.other.borrow().is_some() || disk.missing.get());
        }
        node.restart();
        self.disturb();
    }

    /// Ends all faults but two: disks stay unplugged, and shelves stay taken.
    /// Disks may hang for up to that long.
    pub fn calm_down(&self, hang: Duration) {
        self.set_away(false);
        self.set_lossy(false);
        self.end_twin();
        compio_sim::fs::Disk::current().stop_failing();
        for disk in &self.disks {
            disk.disarm(hang);
        }
    }

    /// Notes that something happens to the store or the node.
    pub fn disturb(&self) {
        self.quiet_from.set(elapsed() + SETTLE);
    }
}
