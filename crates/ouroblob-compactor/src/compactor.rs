//! The compactor, how it works, and what it does in a round.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::future::select;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Error as CatalogError;
use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Meta;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::NodeId;

use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::groups::MAX_WAIT;
use crate::groups::Troubles;
use crate::repair::Mended;
use crate::survey::KnownVolumes;
use crate::survey::Survey;
use crate::view::ClusterView;
use crate::view::Shelves;
use crate::watched::Watched;

/// How often to look whether this process is still the compactor.
const CLAIM_EVERY: Duration = Duration::from_secs(5);
/// How long the store may take to say so.
const CLAIM_TIMEOUT: Duration = Duration::from_secs(5);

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
    pub(crate) rate: Rate,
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
    pub(crate) mended: RefCell<Option<Mended>>,
    /// When it was last known of all damaged volumes whether the catalog lists them.
    pub(crate) listed: Cell<Option<Instant>>,
    /// Which was the last turn of a volume to be checked.
    pub(crate) checked: RefCell<HashMap<VolumeKey, u64>>,
    /// Whether records with too few good copies were left alone since they are new.
    pub(crate) has_young: Cell<bool>,
    /// What was done in this round.
    numbers: Cell<Numbers>,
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
        let rate = Rate::new(options.max_rate);
        let view = Rc::<RefCell<Rc<ClusterView>>>::default();
        Ok(Self {
            catalog,
            again: Again::default(),
            cluster,
            nodes: Watched::new(nodes, view.clone()),
            options,
            rate,
            known: KnownVolumes::default(),
            saved: RefCell::default(),
            troubles: Troubles::default(),
            group_failed: Cell::default(),
            distrusted: RefCell::default(),
            view,
            survey: RefCell::default(),
            paused: Cell::default(),
            shelves: Shelves::new(options.repair_after),
            mended: RefCell::default(),
            listed: Cell::default(),
            checked: RefCell::default(),
            has_young: Cell::default(),
            numbers: Cell::default(),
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
        let work = async {
            self.survey_take().await?;
            // What has lost copies goes first, and again before each thing that takes a while
            self.step().await;
            self.free_all().await;
            let scheme = self.scheme().await?;
            let sources = self.groups_look(scheme.is_some()).await;
            // What a group leaves that fails takes space until it is old
            let may_make = self.group_failed.get().is_none_or(|(at, wait)| at.elapsed() >= wait);
            let made = match scheme {
                Some(scheme) if may_make => self.groups_make(scheme, sources).await,
                Some(_) => Ok(()),
                // There should be no groups any more
                None => self.groups_scatter(sources).await,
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
            self.check_all().await;
            Ok::<_, Error>(())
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
        let mut numbers = self.numbers.get();
        change(&mut numbers);
        self.numbers.set(numbers);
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
                    Ok(numbers) => tracing::info!("{numbers}"),
                    Err(error) => tracing::warn!(%error, "can't find the nodes"),
                }
                sleep(self.options.interval).await;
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
                    select(pin!(rounds()), pin!(is_mine())).await;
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
    /// About how large the volumes of a group are.
    pub group_volume: u64,
    /// About how many bytes it reads in a second.
    pub max_rate: u64,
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
            group_volume: 256 << 20,
            max_rate: 100 << 20,
            look_again: 6 * HOUR,
            repair_interval: HOUR,
            repair_after: HOUR,
            settle_time: HOUR / 12,
            check_interval: 30 * 24 * HOUR,
        }
    }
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
    /// How many volumes must stay although nobody knows what is in them, and other
    /// things that couldn't be done.
    pub problems: u64,
}

impl fmt::Display for Numbers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "read {} volumes, freed {} with {} bytes, moved {} bytes, made {} groups, freed {}, made {} copies, {} problems",
            self.volumes_read,
            self.volumes_freed,
            self.bytes_freed,
            self.bytes_moved,
            self.groups_made,
            self.groups_freed,
            self.copies_made,
            self.problems
        )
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

/// Keeps what is read below a number of bytes per second.
#[derive(Debug)]
pub(crate) struct Rate {
    per_second: u64,
    /// When all that was taken so far has had its time.
    done: Cell<Instant>,
}

impl Rate {
    pub(crate) fn new(per_second: u64) -> Self {
        Self { per_second: per_second.max(1), done: Cell::new(Instant::now()) }
    }

    /// Waits until as many bytes may be read, after those that were taken before.
    pub(crate) async fn take(&self, bytes: u64) {
        let start = self.done.get().max(Instant::now());
        self.done.set(start + Duration::from_secs_f64(bytes as f64 / self.per_second as f64));
        let wait = start.saturating_duration_since(Instant::now());
        if !wait.is_zero() {
            compio::time::sleep(wait).await;
        }
    }
}

#[cfg(all(test, compio_sim))]
#[path = "tests/compactor.rs"]
mod tests;
