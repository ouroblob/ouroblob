use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::future::select;
use ouroblob_catalog::Catalog;

use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;

use ouroblob_meta::Meta;
use ouroblob_types::NodeId;

use crate::CompactorOptions;
use crate::Error;
use crate::Nodes;
use crate::Numbers;
use crate::VolumeKey;
use crate::again::Again;
use crate::cluster_view::ClusterView;
use crate::known::KnownVolumes;
use crate::mend::Mended;
use crate::presence::Shelves;
use crate::rate::Rate;
use crate::survey::Survey;
use crate::trouble::Troubles;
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
    /// When a group could not be made.
    group_failed: Cell<Option<Instant>>,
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
        if let Err(error) = self.round_with().await {
            self.note_problem();
            tracing::warn!(%error, "a round has stopped early");
        }
        Ok(self.numbers.get())
    }

    async fn round_with(&self) -> Result<(), Error> {
        self.survey_take().await?;
        self.step().await;
        self.free_all().await;
        let scheme = self.scheme().await?;
        let sources = self.groups_look(scheme.is_some()).await;
        // What a group leaves that fails takes space until it is old
        let may_make = self.group_failed.get().is_none_or(|at| at.elapsed() >= self.options.repair_interval);
        let made = match scheme {
            Some(scheme) if may_make => self.groups_make(scheme, sources).await,
            Some(_) => Ok(()),
            // There should be no groups any more
            None => self.groups_scatter(sources).await,
        };
        if let Err(error) = made {
            self.group_failed.set(Some(Instant::now()));
            self.note_problem();
            tracing::warn!(%error, "can't make a group");
        }
        // What fills no group stays as copies
        self.empty_all().await;
        self.check_all().await;
        Ok(())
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
        let mut last = None;
        loop {
            match self.cluster.compactor_claim().await {
                Ok(_) => {
                    last = None;
                    tracing::info!("this is the compactor now");
                    // Whatever it does stops at once when the claim is lost
                    select(pin!(self.work()), pin!(self.until_lost())).await;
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

    async fn work(&self) {
        loop {
            match self.round().await {
                Ok(numbers) => tracing::info!("{numbers}"),
                Err(error) => tracing::warn!(%error, "can't find the nodes"),
            }
            sleep(self.options.interval).await;
        }
    }

    /// Waits until this process may not be the compactor any more.
    async fn until_lost(&self) {
        loop {
            sleep(CLAIM_EVERY).await;
            match timeout(CLAIM_TIMEOUT, self.cluster.compactor_claim()).await {
                Ok(Ok(Claim::Kept)) => {}
                _ => return,
            }
        }
    }
}
