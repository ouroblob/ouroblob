use std::cell::Cell;
use std::cell::RefCell;
use std::path::Path;
use std::time::Duration;

use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::time::elapsed;
use ouroblob_meta::MemoryMeta;
use ouroblob_node::Ctl;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;

use crate::RemoteMeta;
use crate::plug;
use crate::plug_unknown;
use crate::unplug;

/// A node has dealt with everything that happened when this has passed: it
/// measures each shelf every 30 seconds, and all else is done more often.
pub(crate) const SETTLE: Duration = Duration::from_secs(60);
/// A disk that takes longer counts as failing.
const PATIENCE: Duration = Duration::from_secs(11);
const EIO: i32 = 5;
const ENOENT: i32 = 2;

/// A disk of the node of a [`Scene`](crate::Scene), and what has happened to it.
#[derive(Debug)]
pub struct SceneDisk {
    /// Its kind.
    pub kind: Disk,
    /// The number of its shelf and its UUID.
    pub number: u64,
    /// Whether it is unplugged.
    pub(crate) missing: Cell<bool>,
    /// Whether another disk is where it was.
    pub(crate) covered: Cell<bool>,
    /// The other node that has claimed its shelf.
    pub other: RefCell<Option<MemoryMeta>>,
    /// Whether the node has a reason to give it up.
    pub(crate) taken: Cell<bool>,
    /// Whether the process of the node must know its kind.
    pub(crate) known: Cell<bool>,
    /// Whether a writer got an error of the disk.
    pub(crate) bad: Cell<bool>,
    /// When the process of the node was started.
    pub(crate) process_since: Cell<Duration>,
    /// When the node began to use it.
    pub(crate) used_since: Cell<Option<Duration>>,
    /// Where it is, after all places where it was.
    places: RefCell<Vec<Place>>,
    armed: RefCell<Vec<Armed>>,
    quiet_from: Cell<Duration>,
}

/// A directory where a disk is or was.
#[derive(Clone, Copy, Debug)]
struct Place {
    /// Such as `/ouroblob/disk1`.
    dir: &'static str,
    since: Duration,
    until: Duration,
}

impl Place {
    fn new(dir: &'static str) -> Self {
        Self { dir, since: elapsed(), until: Duration::MAX }
    }
}

/// Something that goes wrong as soon as the disk has done some more operations.
#[derive(Debug)]
struct Armed {
    filter: OpFilter,
    ops: u64,
    lasts: Duration,
}

impl SceneDisk {
    pub(crate) fn new(dir: &'static str, kind: Disk, number: u64) -> Self {
        Self {
            kind,
            number,
            missing: Cell::default(),
            covered: Cell::default(),
            other: RefCell::default(),
            taken: Cell::default(),
            known: Cell::default(),
            bad: Cell::default(),
            process_since: Cell::default(),
            used_since: Cell::default(),
            places: RefCell::new(vec![Place::new(dir)]),
            armed: RefCell::default(),
            quiet_from: Cell::default(),
        }
    }

    /// Its directory, or the one where it was before it was unplugged.
    pub fn dir(&self) -> &'static str {
        self.places.borrow().last().expect("it was plugged in at the start").dir
    }

    /// Whether its shelf may still be in use at that directory, though it has moved. What
    /// it writes there would land on the disk that comes next.
    pub(crate) fn may_write_at(&self, dir: &str) -> bool {
        self.places.borrow().iter().any(|place| place.dir == dir) && !self.is_quiet()
    }

    /// Plugs it in again, now at that directory.
    ///
    /// # Panics
    ///
    /// When the simulated disk fails, or it isn't unplugged.
    pub async fn plug_at(&self, dir: &'static str) {
        assert!(self.missing.get() && !self.covered.get(), "something is at {}", self.dir());
        self.places.borrow_mut().last_mut().expect("it was plugged in at the start").until = elapsed();
        self.places.borrow_mut().push(Place::new(dir));
        // It has not looked there yet
        self.known.set(false);
        self.set_missing(false).await;
        // It lets go of it at the old place first
        self.disturb(Duration::from_secs(30));
    }

    /// Unplugs it, or plugs it in. Does nothing while faults are still to come, since
    /// they would hit this.
    ///
    /// # Panics
    ///
    /// When the simulated disk fails.
    pub async fn set_missing(&self, missing: bool) {
        if self.is_armed() {
            return;
        }
        // The node may notice before it is done
        self.disturb(Duration::ZERO);
        self.taken.set(self.taken.get() || missing);
        let plugged = async || plug(self.dir(), self.number.into(), self.kind).await;
        let done = if missing { unplug(self.dir(), self.number.into()).await } else { plugged().await };
        done.expect("the disk works");
        self.missing.set(missing);
        self.covered.set(false);
        self.disturb(Duration::ZERO);
    }

    /// Puts a disk in its place that the node can't use. Nothing may be written to
    /// that one, or this one can't come back.
    ///
    /// # Panics
    ///
    /// When the simulated disk fails.
    pub async fn cover(&self) {
        self.set_missing(true).await;
        if self.missing.get() {
            plug_unknown(self.dir(), u128::from(self.number) + 100).await.expect("the disk works");
            self.covered.set(true);
        }
    }

    /// Makes the operation number `nth` from now on in its directory fail.
    pub fn fail_at(&self, nth: u64, errno: i32) {
        let filter = OpFilter::any().under(self.dir());
        self.arm(nth, Duration::ZERO, &filter);
        compio_sim::fs::Disk::current().fail_at(nth, errno, filter);
    }

    /// Makes each of the next operations take that long. If the node doesn't use
    /// the disk, it hangs as soon as the node looks which one it is.
    ///
    /// Returns false while other faults are still to come, and does nothing, since
    /// they would add up.
    pub fn hang(&self, operations: u64, lasts: Duration) -> bool {
        if self.is_armed() {
            return false;
        }
        let filter = match self.used_since.get() {
            Some(_) => OpFilter::any().under(self.dir()),
            None => OpFilter::any().under(format!("{}.uuid", self.dir())).kinds([DiskOp::Read]),
        };
        self.arm(operations, lasts, &filter);
        for nth in 1..=operations {
            compio_sim::fs::Disk::current().pause_at(nth, lasts, filter.clone());
        }
        true
    }

    fn arm(&self, nth: u64, lasts: Duration, filter: &OpFilter) {
        let ops = compio_sim::fs::Disk::current().ops(filter) + nth;
        self.armed.borrow_mut().push(Armed { filter: filter.clone(), ops, lasts });
    }

    /// Whether faults are still to come.
    pub(crate) fn is_armed(&self) -> bool {
        self.is_quiet();
        !self.armed.borrow().is_empty()
    }

    /// Forgets the faults that were to come. Those that came may go on for as long
    /// as `lasts`.
    pub(crate) fn disarm(&self, lasts: Duration) {
        self.armed.borrow_mut().clear();
        self.disturb(lasts);
    }

    /// Notes that something happens to it, which goes on for that long.
    pub fn disturb(&self, lasts: Duration) {
        self.quiet_from.set(self.quiet_from.get().max(elapsed() + lasts + SETTLE));
    }

    /// Whether nothing has happened to it for a while.
    pub fn is_quiet(&self) -> bool {
        self.armed.borrow_mut().retain(|armed| {
            let waits = compio_sim::fs::Disk::current().ops(&armed.filter) < armed.ops;
            if !waits {
                self.disturb(armed.lasts);
            }
            waits
        });
        self.armed.borrow().is_empty() && elapsed() >= self.quiet_from.get()
    }

    /// Whether the node has waited in vain for an answer while it measured it.
    pub(crate) fn hangs(&self) -> bool {
        let Some(since) = self.used_since.get() else { return false };
        !self.is_quiet()
            && compio_sim::fs::Disk::current().trace(Path::new(self.dir()).join("volumes")).iter().any(|op| {
                op.kind == DiskOp::ReadDir
                    && op.result.is_none()
                    && op.at >= since
                    && op.at + PATIENCE <= elapsed()
            })
    }

    /// Whether a writer or a measurement of this process has met an error, and the
    /// node must know about it.
    pub(crate) fn has_failed(&self) -> bool {
        if self.bad.get() {
            return true;
        }
        self.places.borrow().iter().any(|place| {
            let mut last_failed = false;
            compio_sim::fs::Disk::current().trace(Path::new(place.dir).join("probe")).iter().any(|op| {
                // A measurement tells its first error, and removes its file after it
                let first = !(last_failed && op.kind == DiskOp::Unlink);
                last_failed = matches!(op.result, Some(Err(_)));
                // It may just have been unplugged
                let gone = op.kind == DiskOp::Open && op.result == Some(Err(ENOENT));
                first
                    && (gone || op.result == Some(Err(EIO)))
                    && op.at >= self.process_since.get().max(place.since)
                    && op.at <= place.until
                    && op.at + PATIENCE <= elapsed()
            })
        })
    }

    /// Its shelf.
    pub fn shelf(&self) -> ShelfId {
        ShelfId::new(self.number)
    }

    /// Whether it is unplugged.
    pub fn is_missing(&self) -> bool {
        self.missing.get()
    }

    pub(crate) fn is_used(&self, ctl: &Ctl<RemoteMeta>) -> bool {
        ctl.shelves().iter().any(|shelf| shelf.info().id == self.shelf())
    }
}
