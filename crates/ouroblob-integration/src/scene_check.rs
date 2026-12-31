use std::path::Path;

use compio_sim::sometimes;
use compio_sim::time::elapsed;
use ouroblob_meta::DiskStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_node::Ctl;
use ouroblob_node::Error;
use ouroblob_types::Disk;

use crate::NodeProcess;
use crate::RemoteMeta;
use crate::Scene;
use crate::SceneDisk;
use crate::scene::GIB;
use crate::scene::NODE;
use crate::scene::OTHER;

/// How the node should be.
impl Scene {
    /// Checks all that must be true at any time, and more of what nothing has
    /// happened to for a while. Returns whether it checked everything.
    ///
    /// # Panics
    ///
    /// When something isn't as it should be.
    pub fn check(&self, node: &NodeProcess) -> bool {
        if let Some(error) = node.take_stopped() {
            assert!(matches!(error, Error::Meta(ouroblob_meta::Error::NodeClaimed { .. })), "{error}");
            node.end_session();
            self.restart(node);
        }
        self.check_used(node);
        let quiet = !self.away.get() && !self.lossy.get() && elapsed() >= self.quiet_from.get();
        if quiet && self.twin.borrow().is_some() {
            assert!(node.ctl().is_none(), "two processes run as the node");
        }
        if !quiet || self.twin.borrow().is_some() {
            return false;
        }

        let ctl = node.ctl().expect("the node has started");
        assert!(self.store.node(NODE).is_some(), "the node is not claimed");
        assert!(self.store.node_stats(NODE).is_some(), "the node was not reported");
        let quiet: Vec<_> = self.disks.iter().filter(|disk| disk.is_quiet()).collect();
        for disk in &quiet {
            self.check_disk(disk, &ctl);
        }
        for disk in &self.disks {
            let hangs = disk.hangs() && !disk.taken.get();
            sometimes!(hangs, "a disk hangs while all else is fine");
            if hangs {
                let stats = self.store.shelf_stats(disk.shelf());
                let status = stats.map(|stats| stats.status);
                assert_eq!(status, Some(ShelfStatus::Failing), "{} hangs", disk.dir());
            }
        }
        if quiet.len() < self.disks.len() {
            return false;
        }
        self.check_node(&ctl);
        self.check_empty(&ctl);
        true
    }

    /// Checks that the directories without a disk are problems, and no others than
    /// those of the disks.
    fn check_empty(&self, ctl: &Ctl<RemoteMeta>) {
        // It may be about to see that something is a file
        let problems =
            ctl.problems().into_iter().filter(|(_, error)| !matches!(**error, Error::NotOpen { .. }));
        for (dir, error) in problems {
            let of_disk = self.disks.iter().any(|disk| dir == Path::new(disk.dir()));
            let empty = self.empty.borrow().iter().any(|empty| dir == Path::new(empty));
            assert!(of_disk || empty, "{} is not there, but {error}", dir.display());
            assert!(of_disk || matches!(*error, Error::NotMounted { .. }), "{error}");
        }
        for empty in &*self.empty.borrow() {
            let told = ctl.problems().iter().any(|(dir, _)| dir == Path::new(empty));
            assert!(told, "{empty} is no problem");
        }
    }

    /// Notes which shelves the node uses, and that it gives up only those that
    /// another one has taken, or whose disk is missing.
    pub(crate) fn check_used(&self, node: &NodeProcess) {
        let Some(ctl) = node.ctl() else { return };
        for disk in &self.disks {
            let count = ctl.shelves().iter().filter(|shelf| shelf.info().id == disk.shelf()).count();
            match (disk.used_since.get(), count) {
                (None, 0) | (Some(_), 1) => {}
                (None, 1) => {
                    disk.known.set(true);
                    disk.used_since.set(Some(elapsed()));
                }
                (Some(_), 0) => {
                    assert!(disk.taken.get(), "{} was given up", disk.dir());
                    disk.taken.set(disk.other.borrow().is_some() || disk.missing.get());
                    disk.used_since.set(None);
                }
                (_, count) => panic!("{} is used {count} times", disk.dir()),
            }
        }
    }

    /// Checks a disk that nothing has happened to for a while.
    fn check_disk(&self, disk: &SceneDisk, ctl: &Ctl<RemoteMeta>) {
        let (dir, id) = (disk.dir(), disk.shelf());
        let problem = ctl.problems().into_iter().find(|(problem, _)| problem == dir.as_ref() as &Path);
        let taken = disk.other.borrow().is_some();
        disk.known.set(disk.known.get() || !disk.missing.get());
        if taken || disk.missing.get() {
            assert!(!disk.is_used(ctl), "{dir} is used: missing {}, taken {taken}", disk.missing.get());
            let (_, error) = problem.unwrap_or_else(|| panic!("{dir} is no problem"));
            let expected = match &*error {
                Error::NotMounted { .. } => disk.missing.get() && !disk.covered.get(),
                Error::Shelf(ouroblob_shelf::Error::UnknownDisk { .. }) => disk.covered.get(),
                Error::Meta(ouroblob_meta::Error::ShelfClaimed { node, .. }) => {
                    !disk.missing.get() && *node == OTHER
                }
                _ => false,
            };
            assert!(expected, "{dir}: missing {}, taken {taken}, but {error}", disk.missing.get());
            // What it has let go of is free for others
            let owner = self.store.shelf_owner(id);
            assert_eq!(owner, taken.then_some(OTHER), "{dir}: missing {}", disk.missing.get());
            assert_eq!(self.store.shelf_stats(id), None, "{dir}: the stats stay");
            return;
        }
        assert!(problem.is_none(), "{dir}: {problem:?}");
        disk.taken.set(false);
        assert_eq!(self.store.shelf_owner(id), Some(NODE), "{dir} is not claimed");
        let stats = self.store.shelf_stats(id).unwrap_or_else(|| panic!("{dir} was not reported"));
        let (status, free_bytes) = expected(disk, ctl).expect("is in use");
        assert_eq!(stats.status, status, "{dir}");
        assert!(
            stats.free_bytes.abs_diff(free_bytes) < stats.total_bytes / 100,
            "{dir}: {stats:?}, {free_bytes}"
        );
    }

    /// Checks what the node says about all its disks.
    fn check_node(&self, ctl: &Ctl<RemoteMeta>) {
        let node = self.store.node_stats(NODE).expect("the node was reported");
        for (kind, stats) in [(Disk::Ssd, node.ssd), (Disk::Hdd, node.hdd)] {
            let mut sum = DiskStats { shelves: stats.shelves, ..DiskStats::default() };
            let disks = || self.disks.iter().filter(|disk| disk.kind == kind);
            // It may have seen one that is missing now, or not. It also forgets one that it knew if
            // it looks for directories while that is gone: when a disk is unplugged here, its
            // directory is renamed, and the empty one comes a moment later
            let known = disks().filter(|disk| disk.known.get() && !disk.missing.get()).count();
            // One that has moved may have left a directory that still counts
            let most = disks().count() + self.empty.borrow().len();
            assert!((known..=most).contains(&(stats.shelves as usize)), "{kind}: {stats:?}");
            for disk in disks() {
                // Users can't write to one that is full, but the compactor can, to free space
                if let Some((status, free_bytes)) = expected(disk, ctl)
                    && status != ShelfStatus::Failing
                {
                    sum.writable += u32::from(status == ShelfStatus::Online);
                    sum.total_bytes += 1 << 40;
                    sum.free_bytes += free_bytes;
                }
            }
            let close = stats.free_bytes.abs_diff(sum.free_bytes) <= sum.total_bytes / 100;
            assert_eq!(DiskStats { free_bytes: 0, ..stats }, DiskStats { free_bytes: 0, ..sum }, "{kind}");
            assert!(close, "{kind}: {stats:?}, {sum:?}");
        }
    }
}

/// How a disk that is used should be reported.
fn expected(disk: &SceneDisk, ctl: &Ctl<RemoteMeta>) -> Option<(ShelfStatus, u64)> {
    let shelf = ctl.shelves().into_iter().find(|shelf| shelf.info().id == disk.shelf())?;
    let free_bytes = shelf.load().free_bytes;
    let status = match free_bytes {
        _ if disk.has_failed() => ShelfStatus::Failing,
        0..GIB => ShelfStatus::Full,
        _ => ShelfStatus::Online,
    };
    Some((status, free_bytes))
}
