use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::future::poll_fn;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::lock::Mutex;
use futures_util::stream;
use futures_util::stream::StreamExt;
use futures_util::task::AtomicWaker;
use ouroblob_meta::AUTO_REGISTER_SHELVES;
use ouroblob_meta::Claim;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_shelf::Directory;
use ouroblob_shelf::Load;
use ouroblob_shelf::Reservation;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Error;
use crate::NodeOptions;
use crate::probe::Found;
use crate::probe::disk_kind;
use crate::probe::list;
use crate::probe::probe;
use crate::stats::VOLUME;
use crate::stats::add_up;
use crate::stats::has_room;
use crate::stats::measure;
use crate::stats::node_changed;
use crate::stats::shelf_changed;

/// How often to look whether the claims are still there.
const CLAIM_EVERY: Duration = Duration::from_secs(10);
/// How often to look for new disks.
const SEARCH_EVERY: Duration = Duration::from_secs(10);
/// How often to try a shelf again that can't be used.
const RETRY_EVERY: Duration = Duration::from_secs(10);
/// How often to measure a shelf.
const MEASURE_EVERY: Duration = Duration::from_secs(30);
/// How long deleted volumes stay in the trash.
const TRASH_AGE: Duration = Duration::from_secs(24 * 60 * 60);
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
    /// One for each directory. Never borrowed across an await.
    slots: RefCell<BTreeMap<PathBuf, Slot>>,
    /// The shelves that were given up while somebody still wrote to them.
    given_up: RefCell<Vec<Open>>,
    /// The shelves that this process may have claimed, also those that it has let go
    /// of since.
    claims: RefCell<BTreeMap<ShelfId, ShelfClaim>>,
    /// The file systems that had an error of the disk. A shelf that is opened anew
    /// doesn't know about it.
    failed: RefCell<HashSet<Uuid>>,
    /// What the cluster was told about the node since it was claimed.
    reported: Cell<Option<NodeStats>>,
    /// Why the last search found nothing.
    found_nothing: RefCell<Option<String>>,
    /// Whether the cluster state could not be reached the last time.
    away: Cell<bool>,
    /// Whether [`shelves`](Self::shelves) or [`shelves_closed`](Self::shelves_closed) has changed.
    changed: Cell<bool>,
    /// Who waits for that.
    waiter: AtomicWaker,
}

/// The place of a shelf, whether it could be opened or not.
#[derive(Debug)]
struct Slot {
    /// Whether the last search found its directory.
    listed: bool,
    /// The kind of its disk, once it was found.
    disk: Option<Disk>,
    /// The file system, once it was found.
    uuid: Option<Uuid>,
    /// The shelf that is in use or about to be opened.
    id: Option<ShelfId>,
    /// Open and claimed, or why not.
    shelf: Result<Open, Arc<Error>>,
}

impl Slot {
    fn new(dir: &Path) -> Self {
        Self {
            listed: true,
            disk: None,
            uuid: None,
            id: None,
            shelf: Err(Arc::new(Error::NotOpen { dir: dir.into() })),
        }
    }
}

/// Whoever needs the claim of a shelf has a clone of this. Once nobody has one any
/// more, the claim is given up, and this is locked until that is done.
type ShelfClaim = Rc<Mutex<()>>;

/// A shelf that is open and claimed.
#[derive(Debug)]
struct Open {
    shelf: Shelf,
    claim: ShelfClaim,
    /// Whether it may get new volumes: not while it is being emptied.
    active: bool,
    /// How it was when it was last measured.
    stats: ShelfStats,
    /// What the cluster was told since it was claimed.
    reported: Option<ShelfStats>,
    /// Whether its record was read since it was claimed. With a claim that is new, the store
    /// may be new, too, and know nothing of the shelf.
    checked: bool,
}

impl<M: Meta> Ctl<M> {
    /// Claims the node, and opens and claims its shelves.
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
        let (slots, given_up, claims) = (RefCell::default(), RefCell::default(), RefCell::default());
        let failed = RefCell::default();
        let (reported, found_nothing, away) = (Cell::default(), RefCell::default(), Cell::default());
        let ctl = Self {
            meta,
            options,
            started_ms,
            slots,
            given_up,
            claims,
            failed,
            reported,
            found_nothing,
            away,
            changed: Cell::default(),
            waiter: AtomicWaker::new(),
        };
        ctl.meta.node_claim(ctl.options.id, ctl.record()).await?;
        for dir in ctl.search().await {
            ctl.open_in_time(&dir).await;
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
        match select(claims, pin!(self.look_after_all())).await {
            Either::Left((error, _)) => error,
            // It never ends
            Either::Right((_, claims)) => claims.await,
        }
    }

    /// Looks after the shelves, also after those whose directories come later.
    async fn look_after_all(&self) {
        let dirs = self.dirs();
        let first = join_all(dirs.iter().map(|dir| self.look_after(dir)));
        let searches = stream::repeat(()).then(|()| async {
            compio::time::sleep(SEARCH_EVERY).await;
            self.search().await
        });
        join(first, searches.for_each_concurrent(None, |dirs| self.look_after_new(dirs))).await;
    }

    /// Opens new shelves one after the other, and looks after each of them.
    async fn look_after_new(&self, dirs: Vec<PathBuf>) {
        let opened = stream::iter(dirs).then(|dir| async {
            self.open_in_time(&dir).await;
            dir
        });
        opened.for_each_concurrent(None, |dir| async move { self.look_after(&dir).await }).await;
    }

    /// Opens a shelf, but leaves a disk that hangs to a later try, so that the next
    /// ones don't wait.
    async fn open_in_time(&self, dir: &Path) {
        if compio::time::timeout(PATIENCE, self.open(dir)).await.is_err() {
            tracing::error!(dir = %dir.display(), "the disk doesn't answer");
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
        self.slots.take();
        self.given_up.take();
        match compio::time::timeout(PATIENCE, self.meta.close()).await {
            Ok(closed) => Ok(closed?),
            Err(_) => Err(Error::ClaimsStay),
        }
    }

    /// Looks for directories, and returns the new ones in the order of their names, so
    /// that new disks get their ids in that order. Lets go of the shelves whose
    /// directories are gone.
    async fn search(&self) -> Vec<PathBuf> {
        let (listed, nothing) = match list(&self.options.dir).await {
            Ok(dirs) if dirs.is_empty() => (BTreeSet::new(), Some("no disk is mounted in it".to_owned())),
            Ok(dirs) => (dirs.into_iter().filter(|dir| !is_ignored(dir)).collect(), None),
            Err(ouroblob_shelf::Error::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                (BTreeSet::new(), Some(source.to_string()))
            }
            Err(error) => {
                self.note_nothing(Some(error.to_string()), false);
                return Vec::new();
            }
        };
        let all_gone = self.let_go_of_gone(&listed);
        self.note_nothing(nothing, all_gone);
        let mut slots = self.slots.borrow_mut();
        let new: Vec<_> = listed.into_iter().filter(|dir| !slots.contains_key(dir)).collect();
        slots.extend(new.iter().map(|dir| (dir.clone(), Slot::new(dir))));
        new
    }

    /// Notes why a search has found nothing, if it hasn't, and logs it once unless
    /// that has been `logged`.
    fn note_nothing(&self, reason: Option<String>, logged: bool) {
        let last = self.found_nothing.replace(reason.clone());
        if let Some(reason) = reason.filter(|reason| !logged && last.as_ref() != Some(reason)) {
            tracing::warn!(dir = %self.options.dir.display(), reason, "can't find any disks");
        }
    }

    /// Lets go of the shelves whose directories aren't `listed` any more. Returns
    /// whether that is so for all shelves, and logs only this then.
    fn let_go_of_gone(&self, listed: &BTreeSet<PathBuf>) -> bool {
        let mut slots = self.slots.borrow_mut();
        for (dir, slot) in &mut *slots {
            slot.listed = listed.contains(dir);
            // Its disk may be at another directory now
            slot.uuid = slot.uuid.filter(|_| slot.listed);
            slot.id = slot.id.filter(|_| slot.listed);
        }
        let gone = slots.iter().filter(|(_, slot)| !slot.listed && slot.shelf.is_ok());
        let gone: Vec<_> = gone.map(|(dir, _)| dir.clone()).collect();
        let all = !gone.is_empty() && slots.values().all(|slot| !slot.listed);
        drop(slots);
        if all {
            let dir = self.options.dir.display();
            tracing::error!(%dir, "all shelves are gone. Is something mounted over them?");
        }
        for dir in gone {
            let error = Error::Gone { dir: dir.clone() };
            if !all {
                tracing::error!(%error, "can't use the shelf");
            }
            self.replace(&dir, Err(error));
        }
        all
    }

    /// Forgets a directory that is gone and has no shelf in use. Returns whether
    /// there is none any more.
    fn forget(&self, dir: &Path) -> bool {
        let mut slots = self.slots.borrow_mut();
        if slots.get(dir).is_some_and(|slot| slot.listed || slot.shelf.is_ok()) {
            return false;
        }
        slots.remove(dir);
        true
    }

    /// Measures a shelf from time to time, or tries again to open it. Each has a
    /// loop of its own, so that a slow disk holds up nothing else. It ends when
    /// the directory is gone.
    async fn look_after(&self, dir: &Path) {
        self.report_shelf(dir).await;
        while !self.forget(dir) {
            let open = self.shelf(dir).is_some();
            compio::time::sleep(if open { MEASURE_EVERY } else { RETRY_EVERY }).await;
            self.drop_given_up();
            match self.shelf(dir) {
                Some(shelf) => self.measure(dir, &shelf).await,
                None if self.forget(dir) => return,
                None => self.open(dir).await,
            }
            self.report_shelf(dir).await;
        }
    }

    /// Measures a shelf, reads its state again, and empties its trash. A disk that hangs
    /// counts as failing until it answers.
    async fn measure(&self, dir: &Path, shelf: &Shelf) {
        let mut measured = pin!(self.stats(dir, shelf));
        let result = loop {
            let measured = compio::time::timeout(PATIENCE, measured.as_mut());
            // The state may change while the disk hangs, too
            match join(measured, self.read_state(dir, shelf)).await.0 {
                Ok(result) => break result,
                Err(_) => {
                    self.note_stats(dir, Err(Error::NoAnswer { shelf: shelf.info().id }));
                    // Again and again, as the claim may get lost, and the report with it
                    self.report_shelf(dir).await;
                }
            }
        };
        match result {
            // Others may have let go of it in the meantime
            Err(Error::OtherDisk { .. } | Error::NotMounted { .. }) if self.shelf(dir).is_none() => {}
            Err(error @ (Error::OtherDisk { .. } | Error::NotMounted { .. })) => self.note(dir, Err(error)),
            // The next search lets go of it
            Err(Error::Gone { .. }) => {}
            Err(error) => self.note_stats(dir, Err(error)),
            Ok(stats) => {
                self.note_stats(dir, Ok(stats));
                clean_trash(shelf).await;
            }
        }
    }

    /// Returns how a shelf is, if its disk is still there. It counts as failing once its
    /// disk had an error, until the process ends.
    async fn stats(&self, dir: &Path, shelf: &Shelf) -> Result<ShelfStats, Error> {
        // First, as measuring it writes to whatever is there
        self.check_disk(dir, shelf).await?;
        let measured = measure(shelf).await;
        self.remember_failure(shelf);
        let mut stats = measured?;
        if self.failed.borrow().contains(&shelf.info().uuid) {
            stats.status = ShelfStatus::Failing;
        }
        Ok(stats)
    }

    /// Checks that the disk of a shelf is still at its directory. Any other error than
    /// those that say that it isn't means that nobody can tell just now.
    async fn check_disk(&self, dir: &Path, shelf: &Shelf) -> Result<(), Error> {
        let look = async {
            let opened = Directory::open(dir).await?;
            match self.options.allow_unmounted {
                true => Ok(Shelf::uuid_find(&opened).await?),
                false => look_at(&opened).await.map(|found| Some(found.uuid)),
            }
        };
        match look.await {
            Ok(uuid) if uuid == Some(shelf.info().uuid) => Ok(()),
            Ok(_) | Err(Error::Shelf(ouroblob_shelf::Error::NoUuid { .. })) => {
                Err(Error::OtherDisk { shelf: shelf.info().id, dir: dir.into() })
            }
            Err(error @ Error::NotMounted { .. }) => Err(error),
            Err(Error::Shelf(ouroblob_shelf::Error::Io { path, source }))
                if path == dir && source.kind() == io::ErrorKind::NotFound =>
            {
                Err(Error::Gone { dir: path })
            }
            Err(error) => Err(error),
        }
    }

    fn remember_failure(&self, shelf: &Shelf) {
        if shelf.load().failing {
            self.failed.borrow_mut().insert(shelf.info().uuid);
        }
    }

    /// Drops the shelves that were given up and that nobody writes to any more.
    /// Until then, the disk may still fail.
    fn drop_given_up(&self) {
        self.given_up.borrow_mut().retain(|open| {
            // First, as it may fail just before the last writer ends
            let written = open.shelf.load().writing > 0;
            self.remember_failure(&open.shelf);
            written
        });
    }

    /// Reads whether a shelf may still get new volumes, and lets go of it if it was
    /// removed, or the cluster doesn't know it any more. Without an answer of the
    /// store, nothing changes.
    async fn read_state(&self, dir: &Path, shelf: &Shelf) {
        let (shelf, uuid) = (shelf.info().id, shelf.info().uuid);
        match compio::time::timeout(PATIENCE, self.meta.shelf_find_fresh(uuid)).await {
            Ok(Ok(record)) => self.note_record(dir, uuid, record.as_ref()),
            unknown => tracing::debug!(%shelf, ?unknown, "can't read the state of the shelf"),
        }
    }

    /// Notes what the cluster knows of a disk, and lets go of its shelf if that isn't what
    /// it was.
    fn note_record(&self, dir: &Path, uuid: Uuid, record: Option<&ShelfRecord>) {
        // Another node may have taken it in the meantime, or another disk may be there
        let Some(shelf) = self.shelf(dir).filter(|shelf| shelf.info().uuid == uuid) else { return };
        let shelf = shelf.info().id;
        let active = match check_record(dir, shelf, record) {
            Ok(active) => active,
            Err(error) => return self.note(dir, Err(error)),
        };
        let mut slots = self.slots.borrow_mut();
        let Some(open) = open_at(&mut slots, dir) else { return };
        if open.active != active {
            tracing::info!(%shelf, active, "the state of the shelf has changed");
            self.changed.set(true);
            self.waiter.wake();
        }
        (open.active, open.checked) = (active, true);
    }

    /// Notes how a shelf is, unless another node has taken it in the meantime.
    fn note_stats(&self, dir: &Path, measured: Result<ShelfStats, Error>) {
        let mut slots = self.slots.borrow_mut();
        let Some(open) = open_at(&mut slots, dir) else { return };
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
    async fn report_shelf(&self, dir: &Path) {
        // The claim must stay until the report is there, which goes away with it
        let (_claim, shelf, stats) = {
            let mut slots = self.slots.borrow_mut();
            let Some(open) = open_at(&mut slots, dir) else { return };
            if open.reported.is_some_and(|last| !shelf_changed(&last, &open.stats)) {
                return;
            }
            // Before the await, during which it may be lost along with the claim
            open.reported = Some(open.stats);
            (open.claim.clone(), open.shelf.info().id, open.stats)
        };
        if let Err(error) = self.meta.shelf_report(shelf, stats).await {
            tracing::debug!(%shelf, %error, "can't report the shelf");
            self.forget_report(dir);
        }
    }

    /// Makes the next report of a shelf go out, whether it has changed or not.
    fn forget_report(&self, dir: &Path) {
        if let Some(open) = open_at(&mut self.slots.borrow_mut(), dir) {
            open.reported = None;
        }
    }

    /// Tells the cluster how much room the node has, if that has changed enough.
    async fn report_node(&self) {
        let stats = {
            let slots = self.slots.borrow();
            let usable = |slot: &Slot| Some(slot.shelf.as_ref().ok().filter(|open| open.active)?.stats);
            let listed = slots.values().filter(|slot| slot.listed);
            add_up(listed.filter_map(|slot| Some((slot.disk?, usable(slot)))))
        };
        if self.reported.get().is_some_and(|last| !node_changed(&last, &stats)) {
            return;
        }
        self.reported.set(Some(stats));
        if let Err(error) = self.meta.node_report(self.options.id, stats).await {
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

    /// Claims the node and its shelves again, and gives up the claims of those that are
    /// not in use any more. The first only reads, unless a claim was lost: the store
    /// drops them if it doesn't hear from a process for a while.
    ///
    /// One that can't be claimed doesn't stop the others. Returns the first error.
    async fn claim_again(&self) -> Result<(), ouroblob_meta::Error> {
        // First which shelves get new data: once the node is claimed again, clients find it
        let dirs = self.dirs();
        let reads = dirs.iter().map(|dir| async {
            let Some(shelf) = self.shelf(dir) else { return Ok(()) };
            let uuid = shelf.info().uuid;
            match self.meta.shelf_find_fresh(uuid).await {
                Ok(record) => self.note_record(dir, uuid, record.as_ref()),
                // The others can be used all the same
                Err(error @ ouroblob_meta::Error::Invalid { .. }) => {
                    tracing::debug!(shelf = %shelf.info().id, %error, "can't read the state of the shelf");
                }
                Err(error) => return Err(error),
            }
            Ok(())
        });
        join_all(reads).await.into_iter().collect::<Result<(), _>>()?;
        let node = match self.meta.node_claim(self.options.id, self.record()).await {
            Ok(Claim::New) => {
                tracing::warn!("claimed the node again");
                self.dirs().iter().for_each(|dir| self.doubt_claim(dir));
                self.reported.set(None);
                Ok(())
            }
            Ok(Claim::Kept) => Ok(()),
            Err(error @ ouroblob_meta::Error::NodeClaimed { .. }) => return Err(error),
            Err(error) => {
                // The claim may be new all the same, if only the answer got lost
                self.dirs().iter().for_each(|dir| self.doubt_claim(dir));
                self.reported.set(None);
                Err(error)
            }
        };
        // All at once, so that a store that doesn't answer takes its time limit
        // only once
        let dirs = self.dirs();
        let shelves = dirs.iter().map(|dir| self.claim_shelf_again(dir));
        let (claimed, released) = join(join_all(shelves), self.release_unused()).await;
        claimed.into_iter().fold(node, Result::and).and(released)
    }

    /// Gives up the claims of the shelves that nobody uses any more, so that other
    /// nodes can have them. Those that fail are tried again the next time.
    async fn release_unused(&self) -> Result<(), ouroblob_meta::Error> {
        self.drop_given_up();
        // A claim can arrive long after nobody waits for it any more, and after it was
        // given up
        let listed = self.meta.shelf_claims().await.map(|shelves| {
            let mut claims = self.claims.borrow_mut();
            for shelf in shelves {
                claims.entry(shelf).or_default();
            }
        });
        let claims: Vec<_> =
            self.claims.borrow().iter().map(|(shelf, claim)| (*shelf, claim.clone())).collect();
        let released = claims.into_iter().map(|(shelf, claim)| self.release(shelf, claim));
        join_all(released).await.into_iter().fold(listed, Result::and)
    }

    async fn release(&self, shelf: ShelfId, claim: ShelfClaim) -> Result<(), ouroblob_meta::Error> {
        // One is in the map, and one is this
        let unused = || Rc::strong_count(&claim) == 2;
        let Some(_releasing) = claim.try_lock().filter(|_| unused()) else { return Ok(()) };
        self.meta.shelf_release(shelf).await?;
        tracing::info!(%shelf, "gave up the shelf");
        // Somebody may wait to claim it again
        if unused() {
            self.claims.borrow_mut().remove(&shelf);
        }
        Ok(())
    }

    /// Keeps the claim of a shelf from being given up, for as long as the result is
    /// there. If that has begun already, this waits until it is done.
    async fn need_claim(&self, shelf: ShelfId) -> ShelfClaim {
        let claim = self.claims.borrow_mut().entry(shelf).or_default().clone();
        drop(claim.lock().await);
        claim
    }

    /// Claims a shelf again, or lets go of it if another node has it, or if the store that
    /// it is claimed from doesn't know it.
    async fn claim_shelf_again(&self, dir: &Path) -> Result<(), ouroblob_meta::Error> {
        let Some(shelf) = self.shelf(dir) else { return Ok(()) };
        let (shelf, uuid) = (shelf.info().id, shelf.info().uuid);
        match self.meta.shelf_claim(shelf, self.options.id).await {
            Ok(Claim::New) => {
                tracing::warn!(%shelf, "claimed the shelf again");
                self.doubt_claim(dir);
            }
            Ok(Claim::Kept) => {}
            Err(error @ ouroblob_meta::Error::ShelfClaimed { .. }) => {
                // The directory may have the shelf of another disk by now
                if self.shelf(dir).is_some_and(|now| now.info().id == shelf) {
                    self.note(dir, Err(error.into()));
                }
                return Ok(());
            }
            Err(error) => {
                // It may be new all the same, if only the answer got lost
                self.doubt_claim(dir);
                return Err(error);
            }
        }
        if open_at(&mut self.slots.borrow_mut(), dir).is_some_and(|open| !open.checked) {
            let record = self.meta.shelf_find_fresh(uuid).await?;
            self.note_record(dir, uuid, record.as_ref());
        }
        Ok(())
    }

    /// Makes the record of a shelf be read again, and its next report go out, as the store
    /// may have forgotten both.
    fn doubt_claim(&self, dir: &Path) {
        if let Some(open) = open_at(&mut self.slots.borrow_mut(), dir) {
            (open.reported, open.checked) = (None, false);
        }
    }

    /// The directories of the shelves.
    fn dirs(&self) -> Vec<PathBuf> {
        self.slots.borrow().keys().cloned().collect()
    }

    /// Returns a shelf, if it can be used.
    fn shelf(&self, dir: &Path) -> Option<Shelf> {
        Some(self.slots.borrow().get(dir)?.shelf.as_ref().ok()?.shelf.clone())
    }

    /// Returns the shelves that can be used.
    pub fn shelves(&self) -> Vec<Shelf> {
        self.dirs().iter().filter_map(|dir| self.shelf(dir)).collect()
    }

    /// Returns those of the [`shelves`](Self::shelves) that get no new data, as they are being
    /// emptied.
    pub fn shelves_closed(&self) -> Vec<Uuid> {
        let slots = self.slots.borrow();
        let open = slots.values().filter_map(|slot| slot.shelf.as_ref().ok());
        open.filter(|open| !open.active).map(|open| open.shelf.info().uuid).collect()
    }

    /// Waits until [`shelves`](Self::shelves) or [`shelves_closed`](Self::shelves_closed) has
    /// changed since this returned the last time. Only one can wait at a time.
    pub async fn shelves_changed(&self) {
        poll_fn(|context| {
            self.waiter.register(context.waker());
            if self.changed.take() { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
    }

    /// Returns the directories of the shelves that can't be used, and why, but not
    /// those that are gone.
    pub fn problems(&self) -> Vec<(PathBuf, Arc<Error>)> {
        let problem =
            |(dir, slot): (&PathBuf, &Slot)| Some((dir.clone(), slot.shelf.as_ref().err()?.clone()));
        self.slots.borrow().iter().filter(|(_, slot)| slot.listed).filter_map(problem).collect()
    }

    /// Reserves a volume on that kind of disk. Of the shelves that work and have
    /// room, each gets as many of those being written as it has of the free space.
    ///
    /// # Errors
    ///
    /// When there is no such shelf.
    pub fn reserve(&self, disk: Disk) -> Result<Reservation, Error> {
        self.reserve_elsewhere(disk, 0, &[])
    }

    /// Like [`reserve`](Self::reserve), for a volume of about `len` bytes that must not be
    /// on some shelves.
    ///
    /// # Errors
    ///
    /// When there is no such shelf.
    pub fn reserve_elsewhere(&self, disk: Disk, len: u64, avoid: &[ShelfId]) -> Result<Reservation, Error> {
        // Those with more free space get more, in proportion
        let share = |load: &Load| (load.writing + 1) as f64 / load.free_bytes as f64;
        // What it needs more than others
        let extra = len.saturating_sub(VOLUME);
        let slots = self.slots.borrow();
        slots
            .values()
            .filter_map(|slot| slot.shelf.as_ref().ok())
            .filter(|open| open.shelf.info().disk == disk && !avoid.contains(&open.shelf.info().id))
            .filter(|open| open.active && open.stats.status != ShelfStatus::Failing)
            .map(|open| &open.shelf)
            .filter(|shelf| !self.failed.borrow().contains(&shelf.info().uuid))
            // It may be different from when it was measured
            .map(|shelf| (shelf, shelf.load()))
            .filter(|(_, load)| !load.failing && !load.full)
            .filter(|(_, load)| has_room(load.free_bytes.saturating_sub(extra), load.writing))
            .min_by(|(_, a), (_, b)| share(a).total_cmp(&share(b)))
            .map(|(shelf, _)| shelf.volume_reserve())
            .ok_or(Error::NoShelf { disk })
    }

    /// Opens a shelf, and notes whether it can be used. Forgets it if it is no
    /// directory.
    async fn open(&self, dir: &Path) {
        let opened = match compio::fs::metadata(dir).await {
            Ok(found) if !found.is_dir() => {
                self.slots.borrow_mut().remove(dir);
                return;
            }
            Ok(_) => self.open_directory(dir).await,
            Err(source) => Err(ouroblob_shelf::Error::Io { path: dir.into(), source }.into()),
        };
        self.note(dir, opened);
    }

    /// Notes whether a shelf can be used from now on.
    fn note(&self, dir: &Path, shelf: Result<Open, Error>) {
        let path = dir.display();
        match (&shelf, self.slots.borrow().get(dir).map(|slot| &slot.shelf)) {
            (Ok(open), _) => {
                tracing::info!(dir = %path, shelf = %open.shelf.info().id, "opened the shelf");
            }
            // It is tried again and again
            (Err(error), Some(Err(last))) if error.to_string() == last.to_string() => {}
            (Err(error), _) => tracing::error!(dir = %path, %error, "can't use the shelf"),
        }
        self.replace(dir, shelf);
    }

    /// Like [`note`](Self::note), without a word in the log.
    fn replace(&self, dir: &Path, shelf: Result<Open, Error>) {
        let mut slots = self.slots.borrow_mut();
        let Some(slot) = slots.get_mut(dir) else { return };
        slot.id = shelf.as_ref().ok().map(|open| open.shelf.info().id);
        if shelf.is_ok() || slot.shelf.is_ok() {
            self.changed.set(true);
            self.waiter.wake();
        }
        if let Ok(last) = std::mem::replace(&mut slot.shelf, shelf.map_err(Arc::new)) {
            self.given_up.borrow_mut().push(last);
            self.drop_given_up();
        }
    }

    async fn open_directory(&self, dir: &Path) -> Result<Open, Error> {
        // Once for all: if the disk is taken away, nothing may land on what is there then
        let opened = Directory::open(dir).await?;
        let found = self.find(dir, &opened).await?;
        self.open_found(dir, opened, found).await
    }

    /// Finds the file system of a shelf, which no other shelf may be on.
    async fn find(&self, dir: &Path, opened: &Directory) -> Result<Found, Error> {
        let not_open = || Error::NotOpen { dir: dir.into() };
        let look = async {
            if !self.options.allow_unmounted {
                return look_at(opened).await;
            }
            // Others may share the disk, so it gets a UUID of its own
            let uuid = Shelf::uuid_create(opened).await?;
            Ok(probe(opened, Some(uuid)).await?)
        };
        let found = look.await;
        // Without an await until it is noted, as others may look at the same time
        let mut slots = self.slots.borrow_mut();
        slots.get_mut(dir).ok_or_else(not_open)?.uuid = None;
        let found = found?;
        if let Some((other, _)) = slots.iter().find(|(_, slot)| slot.uuid == Some(found.uuid)) {
            return Err(Error::SameDisk { dir: dir.into(), other: other.clone() });
        }
        slots.get_mut(dir).ok_or_else(not_open)?.uuid = Some(found.uuid);
        Ok(found)
    }

    /// Registers, opens and claims a shelf. A crash at any point is fine: the
    /// next start goes on from there.
    async fn open_found(&self, dir: &Path, opened: Directory, found: Found) -> Result<Open, Error> {
        let uuid = found.uuid;
        let is_known = |record: &ShelfRecord| record.state != ShelfState::Registered;
        let record = match self.meta.shelf_find(uuid).await?.filter(is_known) {
            Some(record) => record,
            // What is remembered may be old, and another node have filled the disk since
            None => match self.meta.shelf_find_fresh(uuid).await? {
                Some(record) => record,
                None => self.register(dir, &opened, found).await?,
            },
        };
        // Linux may say something else now
        let (id, disk) = (record.id, record.shelf.disk);
        self.note_kind(dir, disk);
        if record.state == ShelfState::Removed {
            return Err(Error::Removed { shelf: id });
        }
        if self.given_up.borrow().iter().any(|open| open.shelf.info().uuid == uuid) {
            // Somebody still writes to it
            return Err(ouroblob_shelf::Error::Locked { dir: dir.into() }.into());
        }
        self.take_id(dir, id)?;
        // Later its data must be there: an empty disk would hide that it's lost
        let new = record.state == ShelfState::Registered;
        let options = ouroblob_shelf::ShelfOptions { id, uuid, disk, create: new };
        let shelf = Shelf::open_in(opened, options).await?;
        let stats = self.stats(dir, &shelf).await?;
        if new {
            // Nobody writes before it is active, so these came with the disk
            if !shelf.volume_list().await?.is_empty() {
                return Err(Error::Foreign { dir: dir.into() });
            }
            self.meta.shelf_set_state(uuid, ShelfState::Registered, ShelfState::Active).await?;
        }
        // Before it is claimed, as that may be done also if there is no answer
        let claim = self.need_claim(id).await;
        self.meta.shelf_claim(id, self.options.id).await?;
        // The store may have lost its data since it was read, or got an older one
        let active = check_record(dir, id, self.meta.shelf_find_fresh(uuid).await?.as_ref())?;
        Ok(Open { shelf, claim, active, stats, reported: None, checked: true })
    }

    /// Notes which shelf is about to be opened, unless another disk has the same id.
    fn take_id(&self, dir: &Path, id: ShelfId) -> Result<(), Error> {
        let mut slots = self.slots.borrow_mut();
        let used = slots.iter().any(|(other, slot)| other != dir && slot.id == Some(id));
        if used || self.given_up.borrow().iter().any(|open| open.shelf.info().id == id) {
            return Err(Error::SameShelf { shelf: id, dir: dir.into() });
        }
        slots.get_mut(dir).ok_or_else(|| Error::NotOpen { dir: dir.into() })?.id = Some(id);
        Ok(())
    }

    /// Registers the disk at `dir`, if it has no shelf yet and the config allows it.
    async fn register(&self, dir: &Path, opened: &Directory, found: Found) -> Result<ShelfRecord, Error> {
        // First, as the disk gets an id for good
        if let Some(shelf) = Shelf::find(opened).await? {
            return Err(Error::UnknownShelf { shelf: shelf.id, dir: dir.into() });
        }
        let disk = disk_kind(opened).await?;
        self.note_kind(dir, disk);
        if !self.meta.config_get(AUTO_REGISTER_SHELVES).await? {
            return Err(Error::NotRegistered { dir: dir.into(), uuid: found.uuid });
        }
        let shelf = NewShelf {
            uuid: found.uuid,
            disk,
            zone: self.options.zone.clone(),
            capacity_bytes: found.capacity_bytes,
            filesystem: found.filesystem,
            device: found.device,
            serial: found.serial,
        };
        Ok(self.meta.shelf_register(shelf).await?)
    }

    fn note_kind(&self, dir: &Path, disk: Disk) {
        if let Some(slot) = self.slots.borrow_mut().get_mut(dir) {
            slot.disk = Some(disk);
        }
    }

    /// What the cluster is told about the node.
    fn record(&self) -> NodeRecord {
        NodeRecord {
            data_address: self.options.data_address.clone(),
            replica_address: self.options.replica_address.clone(),
            zone: self.options.zone.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            started_ms: self.started_ms,
        }
    }
}

/// Removes old volumes from the trash of a shelf. If it can't, the next time will do.
async fn clean_trash(shelf: &Shelf) {
    let id = shelf.info().id;
    match compio::time::timeout(PATIENCE, shelf.trash_clean(TRASH_AGE)).await {
        Ok(Ok(0)) => {}
        Ok(Ok(volumes)) => tracing::info!(shelf = %id, volumes, "emptied the trash"),
        Ok(Err(error)) => tracing::debug!(shelf = %id, %error, "can't empty the trash"),
        Err(_) => tracing::debug!(shelf = %id, "can't empty the trash: no answer"),
    }
}

/// Finds out what is mounted at a directory, where something must be.
async fn look_at(dir: &Directory) -> Result<Found, Error> {
    let found = probe(dir, None).await;
    let mount_point = match &found {
        Ok(found) => found.mount_point,
        // A container may have a file system that has none
        Err(ouroblob_shelf::Error::NoUuid { mount_point, .. }) => *mount_point,
        Err(_) => return Ok(found?),
    };
    match mount_point {
        Some(false) => Err(Error::NotMounted { dir: dir.path().into() }),
        None => Err(Error::UnknownMount { dir: dir.path().into() }),
        Some(true) => Ok(found?),
    }
}

/// Returns whether a shelf may get new volumes, by what the cluster knows of its disk. Fails
/// if that isn't the shelf that the disk has.
fn check_record(dir: &Path, shelf: ShelfId, record: Option<&ShelfRecord>) -> Result<bool, Error> {
    let Some(record) = record else { return Err(Error::UnknownShelf { shelf, dir: dir.into() }) };
    match record.state {
        ShelfState::Active | ShelfState::Draining | ShelfState::Drained if record.id == shelf => {
            Ok(record.state == ShelfState::Active)
        }
        ShelfState::Removed if record.id == shelf => Err(Error::Removed { shelf }),
        // It was active before
        _ => Err(Error::OtherRecord { shelf, dir: dir.into() }),
    }
}

/// The shelf in `dir`, if it can be used.
fn open_at<'a>(slots: &'a mut BTreeMap<PathBuf, Slot>, dir: &Path) -> Option<&'a mut Open> {
    slots.get_mut(dir)?.shelf.as_mut().ok()
}

/// Whether the name starts with a dot, or is what ext4 makes at the root of a disk.
fn is_ignored(path: &Path) -> bool {
    let ignored = |name: &OsStr| name.as_encoded_bytes().starts_with(b".") || name == "lost+found";
    path.file_name().is_some_and(ignored)
}

#[cfg(all(test, compio_sim))]
#[path = "tests/ctl.rs"]
mod tests;
