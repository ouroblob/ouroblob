use std::cell::Cell;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::HashSet;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use ouroblob_meta::AUTO_REGISTER_SHELVES;
use ouroblob_meta::Claim;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;

use crate::Error;
use crate::NodeOptions;
use crate::ShelfOptions;
use crate::probe::probe;
use crate::stats::add_up;
use crate::stats::has_room;
use crate::stats::measure;
use crate::stats::node_changed;
use crate::stats::shelf_changed;

/// How often to look whether the claims are still there.
const CLAIM_EVERY: Duration = Duration::from_secs(10);
/// How often to try a shelf again that can't be used.
const RETRY_EVERY: Duration = Duration::from_secs(10);
/// How often to measure a shelf.
const MEASURE_EVERY: Duration = Duration::from_secs(30);
/// How long to wait for a disk that is opened at the start or measured, and for
/// the cluster state when the node stops.
const PATIENCE: Duration = Duration::from_secs(10);

/// Controls the shelves of a node: opens them, decides where new volumes go, and
/// keeps the cluster informed.
///
/// It has one thread to itself, and hands clones of the shelves to those that
/// read and write.
#[derive(Debug)]
pub struct Ctl<M> {
    meta: M,
    options: NodeOptions,
    started_ms: u64,
    /// One for each shelf of the options. Never borrowed across an await.
    slots: RefCell<Vec<Slot>>,
    /// The shelves that were given up while somebody still wrote to them.
    given_up: RefCell<Vec<Shelf>>,
    /// The file systems that had an error of the disk. A shelf that is opened anew
    /// doesn't know about it.
    failed: RefCell<HashSet<Uuid>>,
    /// What the cluster was told about the node since it was claimed.
    reported: Cell<Option<NodeStats>>,
    /// Whether the cluster state could not be reached the last time.
    away: Cell<bool>,
}

/// The place of a shelf, whether it could be opened or not.
#[derive(Debug)]
struct Slot {
    /// The file system, once it was found.
    uuid: Option<Uuid>,
    /// Open and claimed, or why not.
    shelf: Result<Open, Arc<Error>>,
}

/// A shelf that is open and claimed.
#[derive(Debug)]
struct Open {
    shelf: Shelf,
    /// Whether it may get new volumes: not while it is being emptied.
    active: bool,
    /// How it was when it was last measured.
    stats: ShelfStats,
    /// What the cluster was told since it was claimed.
    reported: Option<ShelfStats>,
}

impl<M: Meta> Ctl<M> {
    /// Claims the node, and opens and claims its shelves. The first node of a
    /// cluster also writes its settings.
    ///
    /// A shelf that can't be used doesn't stop the others: see
    /// [`problems`](Self::problems).
    ///
    /// # Errors
    ///
    /// When the node can't be claimed. After a crash that is so until the claims
    /// of the last process have ended.
    pub async fn start(meta: M, options: NodeOptions) -> Result<Self, Error> {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let started_ms = u64::try_from(since.as_millis()).unwrap_or(u64::MAX);
        let slots = RefCell::new(closed(&options));
        let (given_up, failed) = (RefCell::default(), RefCell::default());
        let (reported, away) = (Cell::default(), Cell::default());
        let ctl = Self { meta, options, started_ms, slots, given_up, failed, reported, away };
        ctl.meta.claim_node(ctl.options.id, ctl.record()).await?;
        ctl.meta.init().await?;
        for index in 0..ctl.options.shelves.len() {
            // The others don't wait for a disk that hangs, which `run` tries again
            if compio::time::timeout(PATIENCE, ctl.open(index)).await.is_err() {
                let dir = ctl.options.shelves[index].dir.display();
                tracing::error!(%dir, "the disk doesn't answer");
            }
        }
        Ok(ctl)
    }

    /// Keeps the claims and looks after the shelves, for as long as the node runs.
    /// It goes on when the cluster state can't be reached, and claims everything
    /// again once it can be.
    ///
    /// Returns why the node has to stop: another process has taken its id.
    pub async fn run(&self) -> Error {
        let claims = pin!(self.keep_claims());
        let shelves = (0..self.options.shelves.len()).map(|index| self.look_after(index));
        match select(claims, pin!(join_all(shelves))).await {
            Either::Left((error, _)) => error,
            // There are no shelves
            Either::Right((_, claims)) => claims.await,
        }
    }

    /// Lets go of the shelves, and gives up all claims, so that the next process
    /// can start at once. It is the last thing to do, when [`run`](Self::run) has
    /// ended or was dropped, and nobody else has a clone of a shelf any more.
    ///
    /// # Errors
    ///
    /// When the cluster state can't be reached. The claims then go away as after a
    /// crash.
    pub async fn stop(&self) -> Result<(), Error> {
        // The disks first, since others may take them as soon as the claims are gone
        self.slots.replace(closed(&self.options));
        self.given_up.take();
        match compio::time::timeout(PATIENCE, self.meta.close()).await {
            Ok(closed) => Ok(closed?),
            Err(_) => Err(Error::ClaimsStay),
        }
    }

    /// Measures a shelf from time to time, or tries again to open it. Each has a
    /// loop of its own, so that a slow disk holds up nothing else.
    async fn look_after(&self, index: usize) {
        loop {
            self.report_shelf(index).await;
            let open = self.shelf(index).is_some();
            compio::time::sleep(if open { MEASURE_EVERY } else { RETRY_EVERY }).await;
            self.drop_given_up();
            match self.shelf(index) {
                Some(shelf) => self.measure(index, &shelf).await,
                None => self.open(index).await,
            }
        }
    }

    /// Measures a shelf, and reads its state again. A disk that hangs counts as
    /// failing until it answers.
    async fn measure(&self, index: usize, shelf: &Shelf) {
        let mut measured = pin!(self.stats(shelf));
        let result = loop {
            let measured = compio::time::timeout(PATIENCE, measured.as_mut());
            // The state may change while the disk hangs, too
            match join(measured, self.read_state(index, shelf)).await.0 {
                Ok(result) => break result.map_err(Error::from),
                Err(_) => {
                    self.note_stats(index, Err(Error::NoAnswer { shelf: shelf.info().id }));
                    // Again and again, as the claim may get lost, and the report with it
                    self.report_shelf(index).await;
                }
            }
        };
        self.note_stats(index, result);
    }

    /// Returns how a shelf is. It counts as failing once its disk had an error, until
    /// the process ends.
    async fn stats(&self, shelf: &Shelf) -> Result<ShelfStats, ouroblob_shelf::Error> {
        let measured = measure(shelf).await;
        self.remember_failure(shelf);
        let mut stats = measured?;
        if self.failed.borrow().contains(&shelf.info().uuid) {
            stats.status = ShelfStatus::Failing;
        }
        Ok(stats)
    }

    fn remember_failure(&self, shelf: &Shelf) {
        if shelf.failing() {
            self.failed.borrow_mut().insert(shelf.info().uuid);
        }
    }

    /// Drops the shelves that were given up and that nobody writes to any more.
    /// Until then, the disk may still fail.
    fn drop_given_up(&self) {
        self.given_up.borrow_mut().retain(|shelf| {
            // First, as it may fail just before the last writer ends
            let written = shelf.writing() > 0;
            self.remember_failure(shelf);
            written
        });
    }

    /// Reads whether a shelf may still get new volumes, and lets go of it if it was
    /// removed. Without an answer of the store, nothing changes.
    async fn read_state(&self, index: usize, shelf: &Shelf) {
        let (shelf, uuid) = (shelf.info().id, shelf.info().uuid);
        let state = match compio::time::timeout(PATIENCE, self.meta.find_shelf(uuid)).await {
            Ok(Ok(Some(record))) => record.state,
            unknown => {
                tracing::debug!(%shelf, ?unknown, "can't read the state of the shelf");
                return;
            }
        };
        // Another node may have taken it in the meantime
        if self.shelf(index).is_none() {
            return;
        }
        if state == ShelfState::Removed {
            self.note(index, Err(Error::Removed { shelf }));
        }
        let Ok(open) = &mut self.slots.borrow_mut()[index].shelf else { return };
        let active = state != ShelfState::Draining;
        if open.active != active {
            tracing::info!(%shelf, ?state, "the state of the shelf has changed");
        }
        open.active = active;
    }

    /// Notes how a shelf is, unless another node has taken it in the meantime.
    fn note_stats(&self, index: usize, measured: Result<ShelfStats, Error>) {
        let Ok(open) = &mut self.slots.borrow_mut()[index].shelf else { return };
        let (shelf, last) = (open.shelf.info().id, open.stats);
        open.stats = match measured {
            Ok(stats) => stats,
            Err(error) => {
                if last.status != ShelfStatus::Failing {
                    tracing::error!(%shelf, %error, "can't measure the shelf");
                }
                ShelfStats { status: ShelfStatus::Failing, ..last }
            }
        };
        if open.stats.status != last.status {
            tracing::warn!(%shelf, status = ?open.stats.status, "the shelf has changed");
        }
    }

    /// Tells the cluster how a shelf is, if that has changed enough.
    async fn report_shelf(&self, index: usize) {
        let (shelf, stats) = {
            let Ok(open) = &mut self.slots.borrow_mut()[index].shelf else { return };
            if open.reported.is_some_and(|last| !shelf_changed(&last, &open.stats)) {
                return;
            }
            // Before the await, during which it may be lost along with the claim
            open.reported = Some(open.stats);
            (open.shelf.info().id, open.stats)
        };
        if let Err(error) = self.meta.report_shelf(shelf, stats).await {
            tracing::debug!(%shelf, %error, "can't report the shelf");
            self.forget_report(index);
        }
    }

    /// Makes the next report of a shelf go out, whether it has changed or not.
    fn forget_report(&self, index: usize) {
        if let Ok(open) = &mut self.slots.borrow_mut()[index].shelf {
            open.reported = None;
        }
    }

    /// Tells the cluster how much room the node has, if that has changed enough.
    async fn report_node(&self) {
        let stats = {
            let slots = self.slots.borrow();
            let usable = |slot: &Slot| Some(slot.shelf.as_ref().ok().filter(|open| open.active)?.stats);
            let shelves = self.options.shelves.iter().zip(slots.iter());
            add_up(shelves.map(|(options, slot)| (options.disk, usable(slot))))
        };
        if self.reported.get().is_some_and(|last| !node_changed(&last, &stats)) {
            return;
        }
        self.reported.set(Some(stats));
        if let Err(error) = self.meta.report_node(self.options.id, stats).await {
            tracing::debug!(%error, "can't report the node");
            self.reported.set(None);
        }
    }

    /// Never waits for a disk, and returns why the node has to stop.
    async fn keep_claims(&self) -> Error {
        loop {
            self.report_node().await;
            compio::time::sleep(CLAIM_EVERY).await;
            match self.claim_again().await {
                Ok(()) if self.away.take() => tracing::info!("reached the cluster state again"),
                Ok(()) => {}
                Err(error @ ouroblob_meta::Error::NodeClaimed { .. }) => return error.into(),
                Err(error) if !self.away.replace(true) => {
                    tracing::warn!(%error, "can't reach the cluster state, and go on without it");
                }
                Err(_) => {}
            }
        }
    }

    /// Claims the node and its shelves again. This only reads, unless a claim was
    /// lost: the store drops them if it doesn't hear from a process for a while.
    ///
    /// One that can't be claimed doesn't stop the others. Returns the first error.
    async fn claim_again(&self) -> Result<(), ouroblob_meta::Error> {
        let node = match self.meta.claim_node(self.options.id, self.record()).await {
            Ok(Claim::New) => {
                tracing::warn!("claimed the node again");
                self.reported.set(None);
                Ok(())
            }
            Ok(Claim::Kept) => Ok(()),
            Err(error @ ouroblob_meta::Error::NodeClaimed { .. }) => return Err(error),
            Err(error) => {
                // The claim may be new all the same, if only the answer got lost
                self.reported.set(None);
                Err(error)
            }
        };
        // All at once, so that a store that doesn't answer takes its time limit
        // only once
        let shelves = (0..self.options.shelves.len()).map(|index| self.claim_shelf_again(index));
        node.and(join_all(shelves).await.into_iter().collect())
    }

    /// Claims a shelf again, or lets go of it if another node has it.
    async fn claim_shelf_again(&self, index: usize) -> Result<(), ouroblob_meta::Error> {
        let Some(shelf) = self.shelf(index).map(|shelf| shelf.info().id) else { return Ok(()) };
        match self.meta.claim_shelf(shelf, self.options.id).await {
            Ok(Claim::New) => {
                tracing::warn!(%shelf, "claimed the shelf again");
                self.forget_report(index);
            }
            Ok(Claim::Kept) => {}
            Err(error @ ouroblob_meta::Error::ShelfClaimed { .. }) => {
                self.note(index, Err(error.into()));
            }
            Err(error) => {
                self.forget_report(index);
                return Err(error);
            }
        }
        Ok(())
    }

    /// Returns a shelf, if it can be used.
    fn shelf(&self, index: usize) -> Option<Shelf> {
        Some(self.slots.borrow()[index].shelf.as_ref().ok()?.shelf.clone())
    }

    /// Returns the shelves that can be used.
    pub fn shelves(&self) -> Vec<Shelf> {
        (0..self.options.shelves.len()).filter_map(|index| self.shelf(index)).collect()
    }

    /// Returns the directories of the shelves that can't be used, and why.
    pub fn problems(&self) -> Vec<(PathBuf, Arc<Error>)> {
        let slots = self.slots.borrow();
        let shelves = self.options.shelves.iter().zip(slots.iter());
        let problem = |(options, slot): (&ShelfOptions, &Slot)| {
            Some((options.dir.clone(), slot.shelf.as_ref().err()?.clone()))
        };
        shelves.filter_map(problem).collect()
    }

    /// Reserves a volume on that kind of disk. Of the shelves that work and have
    /// room, it takes the one with the fewest volumes being written, and among
    /// those the one with the most free space.
    ///
    /// # Errors
    ///
    /// When there is no such shelf.
    pub fn reserve(&self, disk: Disk) -> Result<Reservation, Error> {
        let slots = self.slots.borrow();
        let shelves = self.options.shelves.iter().zip(slots.iter());
        shelves
            .filter(|(options, _)| options.disk == disk)
            .filter_map(|(_, slot)| slot.shelf.as_ref().ok())
            .filter(|open| open.active && open.stats.status != ShelfStatus::Failing)
            .map(|open| &open.shelf)
            // All of this may be different from when it was measured
            .filter(|shelf| !shelf.failing() && !shelf.full())
            .filter_map(|shelf| Some((shelf, shelf.free_bytes().ok()?)))
            .filter(|(shelf, free_bytes)| has_room(*free_bytes, shelf.writing()))
            .min_by_key(|(shelf, free_bytes)| (shelf.writing(), Reverse(*free_bytes)))
            .map(|(shelf, _)| shelf.reserve())
            .ok_or(Error::NoShelf { disk })
    }

    /// Opens a shelf, and notes whether it can be used.
    async fn open(&self, index: usize) {
        let options = &self.options.shelves[index];
        let opened = match self.find(index).await {
            Ok(found) => self.open_found(options, found).await,
            Err(error) => Err(error),
        };
        self.note(index, opened);
    }

    /// Notes whether a shelf can be used from now on.
    fn note(&self, index: usize, shelf: Result<Open, Error>) {
        let dir = self.options.shelves[index].dir.display();
        let slot = &mut self.slots.borrow_mut()[index];
        match (&shelf, &slot.shelf) {
            (Ok(open), _) => tracing::info!(%dir, shelf = %open.shelf.info().id, "opened the shelf"),
            // It is tried again and again
            (Err(error), Err(last)) if error.to_string() == last.to_string() => {}
            (Err(error), _) => tracing::error!(%dir, %error, "can't use the shelf"),
        }
        if let Ok(last) = std::mem::replace(&mut slot.shelf, shelf.map_err(Arc::new)) {
            self.given_up.borrow_mut().push(last.shelf);
            self.drop_given_up();
        }
    }

    /// Finds the file system of a shelf, which no other shelf may be on.
    async fn find(&self, index: usize) -> Result<NewShelf, Error> {
        let ShelfOptions { dir, disk } = &self.options.shelves[index];
        let found = probe(dir, *disk, &self.options.zone).await;
        // Without an await until it is noted, as others may look at the same time
        let mut slots = self.slots.borrow_mut();
        slots[index].uuid = None;
        let found = found?;
        if let Some(other) = slots.iter().position(|slot| slot.uuid == Some(found.uuid)) {
            let other = self.options.shelves[other].dir.clone();
            return Err(Error::SameDisk { dir: dir.clone(), other });
        }
        slots[index].uuid = Some(found.uuid);
        Ok(found)
    }

    /// Registers, opens and claims a shelf. A crash at any point is fine: the
    /// next start goes on from there.
    async fn open_found(&self, options: &ShelfOptions, found: NewShelf) -> Result<Open, Error> {
        let uuid = found.uuid;
        let record = match self.meta.find_shelf(uuid).await? {
            Some(record) => record,
            None if self.meta.setting(AUTO_REGISTER_SHELVES).await? => {
                self.meta.register_shelf(found).await?
            }
            None => return Err(Error::NotRegistered { dir: options.dir.clone(), uuid }),
        };
        let id = record.id;
        if record.state == ShelfState::Removed {
            return Err(Error::Removed { shelf: id });
        }
        if record.shelf.disk != options.disk {
            return Err(Error::WrongDisk {
                shelf: id,
                registered: record.shelf.disk,
                configured: options.disk,
            });
        }

        if self.given_up.borrow().iter().any(|shelf| shelf.info().uuid == uuid) {
            // Somebody still writes to it
            return Err(ouroblob_shelf::Error::Locked { dir: options.dir.clone() }.into());
        }
        // Later its data must be there: an empty disk would hide that it's lost
        let new = record.state == ShelfState::Registered;
        let opened = ouroblob_shelf::ShelfOptions { id, uuid, disk: options.disk, create: new };
        let shelf = Shelf::open(&options.dir, opened).await?;
        if new {
            // Nobody writes before it is active, so these came with the disk
            if !shelf.volumes().await?.is_empty() {
                return Err(Error::Foreign { dir: options.dir.clone() });
            }
            self.meta.set_shelf_state(uuid, ShelfState::Registered, ShelfState::Active).await?;
        }
        let stats = self.stats(&shelf).await?;
        self.meta.claim_shelf(id, self.options.id).await?;
        Ok(Open { shelf, active: record.state != ShelfState::Draining, stats, reported: None })
    }

    /// What the cluster is told about the node.
    fn record(&self) -> NodeRecord {
        NodeRecord {
            zone: self.options.zone.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            started_ms: self.started_ms,
            ..NodeRecord::default()
        }
    }
}

/// The slots of a node before it starts, and after it has stopped.
fn closed(options: &NodeOptions) -> Vec<Slot> {
    let slot = |shelf: &ShelfOptions| {
        let error = Error::NotOpen { dir: shelf.dir.clone() };
        Slot { uuid: None, shelf: Err(Arc::new(error)) }
    };
    options.shelves.iter().map(slot).collect()
}

#[cfg(all(test, compio_sim))]
#[path = "tests/ctl.rs"]
mod tests;
