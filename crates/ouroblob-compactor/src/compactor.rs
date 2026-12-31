//! The compactor, how it works, and what it does in a round.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use futures_channel::oneshot;
use futures_util::future::join3;
use futures_util::future::select;
use futures_util::lock::Mutex;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_metrics::Page;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::archive::ArchiveWork;
use crate::clocks::Agreed;
use crate::compare::Compared;
use crate::groups::MAX_WAIT;
use crate::groups::Troubles;
use crate::repair::Mended;
use crate::spread::Misplaced;
use crate::survey::KnownVolumes;
use crate::survey::Survey;
use crate::values::KeysChecked;
use crate::view::ClusterView;
use crate::view::Shelves;
use crate::watched::Rates;
use crate::watched::Watched;

/// How often to look whether this process is still the compactor.
const CLAIM_EVERY: Duration = Duration::from_secs(5);
/// How long the store may take to say so.
const CLAIM_TIMEOUT: Duration = Duration::from_secs(5);

/// What the largest chunk takes.
const CHUNK_MEMORY: u64 = 8 << 20;
/// What it takes at most to make a group: ten chunks that are read and written, two pieces of
/// each volume, and where its chunks were and are.
const GROUP_MEMORY: u64 = 180 << 20;

/// Frees the space of deleted objects, and repairs what has lost copies.
///
/// It can stop at any point: what it hasn't finished is found again, by this process or
/// by another one.
#[derive(Debug)]
pub struct Compactor<C, M, N> {
    pub(crate) catalog: C,
    pub(crate) again: Again,
    pub(crate) cluster: M,
    pub(crate) nodes: Watched<N>,
    pub(crate) options: CompactorOptions,
    pub(crate) known: KnownVolumes,
    /// The damaged and lost volumes whose used chunks were moved, and when.
    pub(crate) saved: RefCell<HashMap<VolumeKey, Instant>>,
    pub(crate) troubles: Troubles,
    /// When a group could not be made, and how long to wait then.
    group_failed: Cell<Option<(Instant, Duration)>>,
    /// The nodes that have damaged a new volume of a group, and when.
    pub(crate) distrusted: RefCell<HashMap<NodeId, Instant>>,
    /// The nodes and shelves as they were a moment ago.
    pub(crate) view: Rc<RefCell<Rc<ClusterView>>>,
    pub(crate) shelves: Shelves,
    pub(crate) survey: RefCell<Survey>,
    /// When it was last looked for what can't wait.
    pub(crate) paused: Cell<Option<Instant>>,
    /// When the store had lost records the last time, or nobody could tell.
    guards_failed: Cell<Option<Instant>>,
    /// The namespaces that users have, as this round has found them, and when each of them had lost
    /// keys the last time, or nobody could tell.
    pub(crate) namespaces: RefCell<BTreeSet<Uuid>>,
    pub(crate) keys_failed: RefCell<HashMap<Uuid, Instant>>,
    /// What was found when all of them were asked the last time, and the slot for whoever does it.
    pub(crate) keys_checked: RefCell<Option<KeysChecked>>,
    pub(crate) keys_slot: Slots,
    /// The namespaces that chunks have data for, and when one of these was found the last time.
    pub(crate) namespaces_seen: RefCell<HashMap<Uuid, Instant>>,
    pub(crate) mended: RefCell<Option<Mended>>,
    /// When it was last known of all damaged volumes whether the catalog lists them.
    pub(crate) listed: Cell<Option<Instant>>,
    /// `min_age` before this round began, by the clock of the store. Records of pieces that were
    /// written since are new.
    pub(crate) old_ms: Cell<u64>,
    /// The pieces that no key has any more, since which look, and which was the last one that found
    /// that. Also when the last look ended.
    pub(crate) pieces_unneeded: RefCell<HashMap<Uuid, (Instant, Instant)>>,
    pub(crate) pieces_looked: Cell<Option<Instant>>,
    /// Which was the last turn of a volume to be checked.
    pub(crate) checked: RefCell<HashMap<VolumeKey, u64>>,
    /// The copies that are being replaced, as their nodes have just said that they are bad.
    pub(crate) bad: RefCell<HashSet<Offset>>,
    /// What is known from the daily check.
    pub(crate) compared: Cell<Option<Compared>>,
    /// What time it is, as all clocks have said a moment ago.
    pub(crate) agreed: Cell<Option<Agreed>>,
    /// Whether they weren't about the same the last time, or one didn't answer.
    pub(crate) clocks_apart: Cell<bool>,
    /// Whether records with too few good copies were left alone since they are new.
    pub(crate) has_young: Cell<bool>,
    /// Each chunk that is copied takes one.
    pub(crate) chunk_slots: Slots,
    /// Each group that is made takes one.
    pub(crate) group_slots: Slots,
    /// Only one looks for what goes first, and all others wait until that is done.
    pub(crate) stepping: Mutex<()>,
    /// The chunks whose copies should be in other zones, as the last look at all has found them.
    pub(crate) misplaced: RefCell<Vec<Misplaced>>,
    /// Where old data goes, if it goes anywhere.
    pub(crate) archive: Option<ArchiveWork>,
    /// Whether it was told that no new groups are made, as copies are safer.
    pub(crate) keeps_copies: Cell<bool>,
    /// The volumes that were moved to emptier disks as far as possible, and when.
    pub(crate) leveled: RefCell<HashMap<VolumeKey, Instant>>,
    /// Shelves of nodes that have put what was meant for them on a fuller one, and when.
    pub(crate) missed: RefCell<HashMap<ShelfId, Instant>>,
    /// What was done in this round, and since it has started.
    numbers: Cell<Numbers>,
    totals: Cell<Numbers>,
    /// What it has found out when it last looked at all copies.
    pub(crate) found: Cell<Option<CompactorStats>>,
    /// What the loss of a disk or a zone has done or would do, from the same look.
    pub(crate) risks: Cell<Option<Risks>>,
    /// Whether no other process is the compactor.
    is_at_work: Cell<bool>,
    /// When a round has ended the last time.
    round_ended: Cell<Option<Instant>>,
}

impl<C, M, N> Compactor<C, M, N> {
    /// Makes one that has done nothing yet.
    ///
    /// # Errors
    ///
    /// When `min_age` is too short to be safe.
    pub fn new(catalog: C, cluster: M, nodes: N, options: CompactorOptions) -> Result<Self, Error> {
        let least = 2 * options.max_write_time;
        if options.min_age < least {
            return Err(Error::TooYoung { least });
        }
        let view = Rc::<RefCell<Rc<ClusterView>>>::default();
        let rates = Rates::new(options.max_rate, options.repair_rate);
        Ok(Self {
            catalog,
            again: Again::default(),
            cluster,
            nodes: Watched::new(nodes, view.clone(), rates),
            options,
            known: KnownVolumes::default(),
            saved: RefCell::default(),
            troubles: Troubles::default(),
            group_failed: Cell::default(),
            distrusted: RefCell::default(),
            view,
            survey: RefCell::default(),
            paused: Cell::default(),
            guards_failed: Cell::default(),
            namespaces: RefCell::default(),
            keys_failed: RefCell::default(),
            keys_checked: RefCell::default(),
            keys_slot: Slots::new(1),
            namespaces_seen: RefCell::default(),
            shelves: Shelves::new(options.repair_after),
            mended: RefCell::default(),
            listed: Cell::default(),
            old_ms: Cell::default(),
            pieces_unneeded: RefCell::default(),
            pieces_looked: Cell::default(),
            checked: RefCell::default(),
            bad: RefCell::default(),
            compared: Cell::default(),
            agreed: Cell::default(),
            clocks_apart: Cell::default(),
            has_young: Cell::default(),
            chunk_slots: Slots::new(options.max_memory / 4 / CHUNK_MEMORY),
            group_slots: Slots::new(options.max_memory / 4 * 3 / GROUP_MEMORY),
            stepping: Mutex::default(),
            misplaced: RefCell::default(),
            archive: None,
            keeps_copies: Cell::default(),
            leveled: RefCell::default(),
            missed: RefCell::default(),
            numbers: Cell::default(),
            totals: Cell::default(),
            found: Cell::default(),
            risks: Cell::default(),
            is_at_work: Cell::default(),
            round_ended: Cell::default(),
        })
    }
}

impl<C: Catalog, M: Meta + Cluster, N: Nodes> Compactor<C, M, N> {
    /// Goes through everything once, and returns what it has done.
    ///
    /// # Errors
    ///
    /// When it can't find out which nodes there are.
    pub async fn round(&self) -> Result<Numbers, ouroblob_meta::Error> {
        self.numbers.take();
        self.look_around().await?;
        // Until it is known, all of them count as new
        let min_age = u64::try_from(self.options.min_age.as_millis()).unwrap_or(u64::MAX);
        let store_ms = self.cluster.store_time().await.unwrap_or_default();
        self.old_ms.set(store_ms.saturating_sub(min_age));
        match self.again.call(async || self.catalog.value_namespaces().await).await {
            Ok(namespaces) => _ = self.namespaces.replace(namespaces.into_iter().collect()),
            Err(error) => {
                self.note_problem();
                tracing::warn!(%error, "can't tell which namespaces users have");
            }
        }
        if let Err(error) = self.keys_check(Instant::now(), None).await {
            self.note_problem();
            tracing::error!(%error, "no data of values is deleted for now");
        }
        // Each thing that deletes something asks again. This one tells it, also if there is nothing
        // to delete, and writes the guards the first time
        let guards = self.guards_check(Instant::now()).await;
        if let Err(error) = &guards {
            self.note_problem();
            tracing::error!(%error, "nothing is deleted for now");
        }
        let work = async {
            self.survey_take().await?;
            // What has lost copies goes first, and again before each thing that takes a while
            self.step().await;
            if guards.is_ok() {
                self.free_all().await;
            }
            // What it says about groups may be unreadable, which is no reason to do nothing else
            let scheme = self.scheme().await;
            let wanted = scheme.as_ref().ok().copied().flatten();
            let sources = self.groups_look(wanted).await;
            // What a group leaves that fails takes space until it is old
            let may_make = self.group_failed.get().is_none_or(|(at, wait)| at.elapsed() >= wait);
            let made = match scheme {
                Ok(Some(scheme)) if may_make => self.groups_make(scheme, sources).await,
                Ok(Some(_)) => Ok(()),
                // There should be no groups any more
                Ok(None) => self.groups_scatter(sources).await,
                Err(error) => Err(error),
            };
            if let Err(error) = made {
                // Nodes of a newer version write what nobody here can check, and will go on so
                let is_newer = matches!(error, Error::Unknown { .. });
                let wait = if is_newer { MAX_WAIT } else { self.options.repair_interval };
                self.group_failed.set(Some((Instant::now(), wait)));
                self.note_problem();
                tracing::warn!(%error, "can't make a group");
            }
            // What fills no group stays as copies
            self.empty_all().await;
            let compared = self.compare_all().await;
            self.copies_spread().await;
            self.disks_level(wanted).await;
            self.check_all().await;
            self.pieces_clean().await;
            compared
        };
        if let Err(error) = work.await {
            self.note_problem();
            tracing::warn!(%error, "a round has stopped early");
        }
        Ok(self.numbers.get())
    }
}

impl<C, M, N> Compactor<C, M, N> {
    pub(crate) fn count(&self, change: impl FnOnce(&mut Numbers)) {
        // Only the difference is new
        let before = self.numbers.get();
        let mut numbers = before;
        change(&mut numbers);
        self.numbers.set(numbers);
        let mut totals = self.totals.get();
        totals.volumes_read += numbers.volumes_read - before.volumes_read;
        totals.volumes_freed += numbers.volumes_freed - before.volumes_freed;
        totals.bytes_freed += numbers.bytes_freed - before.bytes_freed;
        totals.bytes_moved += numbers.bytes_moved - before.bytes_moved;
        totals.groups_made += numbers.groups_made - before.groups_made;
        totals.groups_freed += numbers.groups_freed - before.groups_freed;
        totals.copies_made += numbers.copies_made - before.copies_made;
        totals.volumes_archived += numbers.volumes_archived - before.volumes_archived;
        totals.bytes_archived += numbers.bytes_archived - before.bytes_archived;
        totals.archived_freed += numbers.archived_freed - before.archived_freed;
        totals.problems += numbers.problems - before.problems;
        self.totals.set(totals);
    }

    /// Writes what it has done, and what it has found out.
    pub fn metrics(&self, page: &mut Page) {
        let one = |page: &mut Page, name: &str, help: &str, value: f64| {
            page.gauge(name, help, [(String::new(), value)]);
        };
        let help = "1 if this process is the compactor, and 0 if it waits for another one to end.";
        one(page, "ouroblob_compactor_at_work", help, f64::from(u8::from(self.is_at_work.get())));
        if let Some(ended) = self.round_ended.get() {
            let help = "How long ago it has gone through everything the last time.";
            one(page, "ouroblob_compactor_round_age_seconds", help, ended.elapsed().as_secs_f64());
        }
        let totals = self.totals.get();
        for (name, help, value) in [
            (
                "volumes_read",
                "How many volumes were read to find out what is used in them.",
                totals.volumes_read,
            ),
            ("volumes_freed", "How many volumes were deleted.", totals.volumes_freed),
            ("bytes_freed", "The size of these.", totals.bytes_freed),
            ("bytes_moved", "How much data was moved to other volumes, or into groups.", totals.bytes_moved),
            ("groups_made", "How many groups were made.", totals.groups_made),
            ("groups_freed", "How many groups were deleted.", totals.groups_freed),
            ("copies_made", "How many copies of chunks were made that were missing.", totals.copies_made),
            ("volumes_archived", "How many volumes were written into the archive.", totals.volumes_archived),
            ("bytes_archived", "How much data was moved into it.", totals.bytes_archived),
            ("archived_freed", "How many volumes were deleted there.", totals.archived_freed),
            ("problems", "What could not be done. The log says why.", totals.problems),
        ] {
            page.counter(&format!("ouroblob_compactor_{name}_total"), help, [("", value)]);
        }
        if let Some(left) = self.archive_waits().filter(|_| self.is_at_work.get()) {
            let help = "How long it deletes nothing in the archive yet, as it waits after each start.";
            one(page, "ouroblob_archive_waits_seconds", help, left.as_secs_f64());
        }
        // Only the one that works knows it, and all of it only once it has looked at everything
        if let Some(found) = self.found.get().filter(|_| self.is_at_work.get()) {
            let help = "How long ago it has looked at the copies of all chunks.";
            let age = now_ms().saturating_sub(found.checked_ms) as f64 / 1e3;
            one(page, "ouroblob_copies_checked_age_seconds", help, age);
            let help = "How many chunks had fewer copies than they should then, as no node had room.";
            one(page, "ouroblob_chunks_short", help, found.chunks_short as f64);
            let help = "How many chunks could not be repaired then.";
            one(page, "ouroblob_chunks_not_repaired", help, found.chunks_failed as f64);
            let help = "How many records could not be read then, so that nobody looks after their data.";
            one(page, "ouroblob_records_unread", help, found.records_unread as f64);
            let help = "1 if the clocks of the machines were apart then, or one didn't answer, so that no lifecycle rule has deleted anything.";
            one(page, "ouroblob_clocks_apart", help, f64::from(u8::from(found.clocks_apart)));
            let help = "How many chunks had several copies on one node then.";
            one(page, "ouroblob_chunks_sharing_node", help, found.chunks_sharing as f64);
            let help = "How many groups had several volumes on one node then.";
            one(page, "ouroblob_groups_sharing_node", help, found.groups_sharing as f64);
            let help = "How many groups lacked a volume, or should leave a shelf, and waited for a node.";
            one(page, "ouroblob_groups_waiting", help, found.groups_waiting as f64);
        }
        if let Some(risks) = self.risks.get().filter(|_| self.is_at_work.get()) {
            let help = "How many groups had more volumes on shelves that were away than can be restored.";
            one(page, "ouroblob_groups_unreadable", help, risks.groups_unreadable as f64);
            let help =
                "How many groups could not be read then without one of the zones, if there are several.";
            one(page, "ouroblob_groups_unsafe", help, risks.groups_unsafe as f64);
            let help = "How many chunks had all their copies in the same zone then, if there are several.";
            one(page, "ouroblob_chunks_in_one_zone", help, risks.chunks_in_one_zone as f64);
        }
        if self.is_at_work.get() {
            let view = self.view();
            let away = view.zones.iter().filter(|(shelf, _)| !view.shelves.contains_key(shelf)).count();
            let help = "How many shelves that may have data no node has now.";
            one(page, "ouroblob_shelves_away", help, away as f64);
        }
        if let Some(Compared { began_ms, bad_copies }) = self.compared.get().filter(|_| self.is_at_work.get())
        {
            let help = "How many copies the daily check has found to be bad that aren't replaced yet.";
            one(page, "ouroblob_check_bad_copies", help, bad_copies as f64);
            if let Some(began_ms) = began_ms {
                let help =
                    "How long ago the last check of a shelf began, of the shelf where that is longest.";
                let age = now_ms().saturating_sub(began_ms) as f64 / 1e3;
                one(page, "ouroblob_check_age_seconds", help, age);
            }
        }
    }

    pub(crate) fn note_problem(&self) {
        self.count(|numbers| numbers.problems += 1);
    }
}

impl<C: Catalog, M: Meta + Cluster, N: Nodes> Compactor<C, M, N> {
    /// Works for as long as no other process does, and waits for it to end if one does.
    /// It can be dropped at any time.
    pub async fn run(&self) {
        let rounds = async || {
            loop {
                match self.round().await {
                    Ok(numbers) => {
                        self.round_ended.set(Some(Instant::now()));
                        tracing::info!("{numbers}");
                    }
                    Err(error) => tracing::warn!(%error, "can't find the nodes"),
                }
                sleep(self.options.interval).await;
            }
        };
        // Next to that, as nothing should wait for a server that is slow or away
        let archive_rounds = async || {
            loop {
                match self.archive_round().await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => {
                        self.note_problem();
                        tracing::warn!(%error, "can't move all that is old into the archive");
                    }
                }
                sleep(self.archive_pause()).await;
            }
        };
        // Until this process may not be the compactor any more
        let is_mine = async || {
            loop {
                sleep(CLAIM_EVERY).await;
                match timeout(CLAIM_TIMEOUT, self.cluster.compactor_claim()).await {
                    Ok(Ok(Claim::Kept)) => {}
                    _ => return,
                }
            }
        };
        let mut last = None;
        loop {
            match self.cluster.compactor_claim().await {
                Ok(_) => {
                    last = None;
                    tracing::info!("this is the compactor now");
                    // Whatever it does stops at once when the claim is lost
                    self.is_at_work.set(true);
                    let work = join3(rounds(), archive_rounds(), self.archive_watch());
                    select(pin!(work), pin!(is_mine())).await;
                    self.is_at_work.set(false);
                    tracing::warn!("this may not be the compactor any more");
                }
                Err(error) => {
                    let reason = Some(error.to_string());
                    if reason != last {
                        tracing::info!(%error, "wait to be the compactor");
                        last = reason;
                    }
                }
            }
            sleep(CLAIM_EVERY).await;
        }
    }
}

impl<C: Catalog, M, N> Compactor<C, M, N> {
    /// Fails if the store has lost records, or had since a look at the catalog began: they may have
    /// come back in the middle of it. So this has to be asked before the look, and after it.
    pub(crate) async fn guards_check(&self, began: Instant) -> Result<(), Error> {
        if let Err(error) = self.again.call(async || self.catalog.guards_check().await).await {
            self.guards_failed.set(Some(Instant::now()));
            return Err(error.into());
        }
        if self.guards_failed.get().is_some_and(|at| at >= began) {
            Err(Error::LostMeanwhile)
        } else {
            Ok(())
        }
    }
}

/// How the compactor works.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CompactorOptions {
    /// How often it looks for something to do.
    pub interval: Duration,
    /// How long ago a volume must have been closed. It must be at least twice
    /// `max_write_time`, which leaves as much for clocks that aren't right.
    pub min_age: Duration,
    /// How long anybody takes at most from writing a chunk until the catalog lists it.
    /// **It must be as long as that of all writers**, or data is lost. Only tests may
    /// change it.
    pub max_write_time: Duration,
    /// How long nothing in a volume must be used before it is deleted, for those who
    /// still read what they have just looked up.
    pub delete_delay: Duration,
    /// Volumes of which less is used than this part, from 0 to 1, are emptied.
    pub max_used: f64,
    /// Whether old data stays as copies where these outlive the loss of a zone, and no group
    /// would. Otherwise groups are spread over the zones as evenly as possible.
    pub zone_safe_groups: bool,
    /// How much fuller than the emptiest disk one can be, as a part of its size from 0 to 1. If
    /// it is more, whole volumes move.
    pub max_difference: f64,
    /// About how large the volumes of a group are.
    pub group_volume: u64,
    /// About how many bytes it reads from each node in a second, and writes to it.
    pub max_rate: u64,
    /// The same while it repairs what was lost.
    pub repair_rate: u64,
    /// About how much memory it takes for the data that it moves. A quarter of that is for
    /// chunks that are copied, and the rest for groups that are made or saved.
    pub max_memory: u64,
    /// How long it goes by what it knows about a volume, before it looks again.
    pub look_again: Duration,
    /// How often it looks at the copies of all chunks.
    pub repair_interval: Duration,
    /// How long a shelf must be away until what it has is copied from others.
    pub repair_after: Duration,
    /// How old a record must be before its chunks get more copies. A writer adds the last ones
    /// itself, after it was told that the others are there.
    pub settle_time: Duration,
    /// How often it reads all old data to find what is damaged.
    pub check_interval: Duration,
    /// How often it lets the nodes compare what they have with what the catalog lists.
    pub compare_interval: Duration,
}

impl Default for CompactorOptions {
    fn default() -> Self {
        const HOUR: Duration = Duration::from_secs(60 * 60);
        Self {
            interval: Duration::from_secs(10 * 60),
            min_age: 24 * HOUR,
            max_write_time: MAX_WRITE_TIME,
            delete_delay: HOUR,
            max_used: 0.5,
            zone_safe_groups: true,
            max_difference: 0.1,
            group_volume: 256 << 20,
            max_rate: 100 << 20,
            repair_rate: 400 << 20,
            max_memory: 1 << 30,
            look_again: 6 * HOUR,
            repair_interval: HOUR,
            repair_after: HOUR,
            settle_time: HOUR / 12,
            check_interval: 30 * 24 * HOUR,
            compare_interval: 24 * HOUR,
        }
    }
}

/// What is lost, or would be with one zone.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Risks {
    pub(crate) groups_unreadable: u64,
    pub(crate) groups_unsafe: u64,
    pub(crate) chunks_in_one_zone: u64,
}

/// What was done in a round.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Numbers {
    /// How many volumes were read to find out what is used in them.
    pub volumes_read: u64,
    /// How many volumes were deleted.
    pub volumes_freed: u64,
    /// The size of these.
    pub bytes_freed: u64,
    /// How many bytes of data were moved out of volumes with little use, or into groups.
    pub bytes_moved: u64,
    /// How many groups were made.
    pub groups_made: u64,
    /// How many groups were deleted.
    pub groups_freed: u64,
    /// How many copies of chunks were made because some were missing.
    pub copies_made: u64,
    /// How many volumes were written into the archive.
    pub volumes_archived: u64,
    /// How many bytes of data were moved into it.
    pub bytes_archived: u64,
    /// How many volumes were deleted there.
    pub archived_freed: u64,
    /// How many volumes must stay although nobody knows what is in them, and other
    /// things that couldn't be done.
    pub problems: u64,
}

impl fmt::Display for Numbers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "read {} volumes, freed {} with {} bytes, moved {} bytes, made {} groups, freed {}, made {} copies, archived {} volumes with {} bytes, freed {}, {} problems",
            self.volumes_read,
            self.volumes_freed,
            self.bytes_freed,
            self.bytes_moved,
            self.groups_made,
            self.groups_freed,
            self.copies_made,
            self.volumes_archived,
            self.bytes_archived,
            self.archived_freed,
            self.problems
        )
    }
}

/// Lets only so many tasks at once have something that takes memory.
#[derive(Debug)]
pub(crate) struct Slots {
    /// How many there are.
    pub(crate) count: usize,
    free: Cell<usize>,
    waiting: RefCell<Vec<oneshot::Sender<()>>>,
}

/// One of the [`Slots`], until it is dropped.
#[derive(Debug)]
pub(crate) struct Slot<'a>(&'a Slots);

impl Slots {
    fn new(count: u64) -> Self {
        let count = usize::try_from(count).unwrap_or(usize::MAX).max(1);
        Self { count, free: Cell::new(count), waiting: RefCell::default() }
    }

    pub(crate) async fn take(&self) -> Slot<'_> {
        loop {
            if let Some(free) = self.free.get().checked_sub(1) {
                self.free.set(free);
                return Slot(self);
            }
            let (sender, is_free) = oneshot::channel();
            self.waiting.borrow_mut().push(sender);
            _ = is_free.await;
        }
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.free.set(self.0.free.get() + 1);
        // All of them, as one may have stopped to wait
        self.0.waiting.take().into_iter().for_each(|waiting| _ = waiting.send(()));
    }
}

/// How long the store may fail until nobody waits for it any more.
const PATIENCE: Duration = Duration::from_secs(15);
/// How long to wait before the first new try, and twice as long each time.
const FIRST_WAIT: Duration = Duration::from_millis(500);

/// Asks the catalog again if its store fails for a moment, so that long work doesn't have to
/// start from the beginning.
#[derive(Debug, Default)]
pub(crate) struct Again {
    /// Since when nothing has worked.
    failing: Cell<Option<Instant>>,
}

impl Again {
    pub(crate) async fn call<T>(
        &self,
        call: impl AsyncFn() -> Result<T, CatalogError>,
    ) -> Result<T, CatalogError> {
        let mut wait = FIRST_WAIT;
        loop {
            let result = call().await;
            match &result {
                Err(CatalogError::Meta(error)) if !matches!(error, MetaError::Invalid { .. }) => {
                    let since = self.failing.get().unwrap_or_else(Instant::now);
                    self.failing.set(Some(since));
                    if since.elapsed() >= PATIENCE {
                        return result;
                    }
                    tracing::debug!(%error, "ask the catalog again");
                    sleep(wait).await;
                    wait *= 2;
                }
                _ => {
                    self.failing.set(None);
                    return result;
                }
            }
        }
    }
}

#[cfg(all(test, compio_sim))]
#[path = "tests/compactor.rs"]
mod tests;
