use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use compio::time::timeout;
use futures_util::future::select;
use ouroblob_catalog::Catalog;
use ouroblob_group::Scheme;
use ouroblob_meta::Claim;
use ouroblob_meta::Cluster;
use ouroblob_meta::GROUP_DATA;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;

use crate::CompactorOptions;
use crate::Error;
use crate::Nodes;
use crate::Numbers;
use crate::VolumeKey;
use crate::cluster_view::ClusterView;
use crate::known::KnownVolumes;
use crate::presence::Shelves;
use crate::rate::Rate;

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
    pub(crate) cluster: M,
    pub(crate) nodes: N,
    pub(crate) options: CompactorOptions,
    pub(crate) rate: Rate,
    pub(crate) known: KnownVolumes,
    /// The damaged and lost volumes whose used chunks were moved, and when.
    pub(crate) saved: RefCell<HashMap<VolumeKey, Instant>>,
    /// When a group could not be made.
    group_failed: Cell<Option<Instant>>,
    /// The nodes that have damaged a new volume of a group, and when.
    pub(crate) distrusted: RefCell<HashMap<NodeId, Instant>>,
    /// The nodes and shelves as they were a moment ago.
    pub(crate) view: RefCell<Rc<ClusterView>>,
    pub(crate) shelves: Shelves,
    /// When the copies of all chunks were last looked at, and which shelves were gone.
    pub(crate) walked: RefCell<Option<(Instant, BTreeSet<ShelfId>)>>,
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
        Ok(Self {
            catalog,
            cluster,
            nodes,
            options,
            rate,
            known: KnownVolumes::default(),
            saved: RefCell::default(),
            group_failed: Cell::default(),
            distrusted: RefCell::default(),
            view: RefCell::default(),
            shelves: Shelves::new(options.repair_after),
            walked: RefCell::default(),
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
        let mut survey = self.survey().await?;
        self.free_all(&survey).await;
        let sources = self.groups_look(&survey).await;
        // What a group leaves that fails takes space until it is old
        let may_make = self.group_failed.get().is_none_or(|at| at.elapsed() >= self.options.repair_interval);
        if let Some(scheme) = self.scheme().await?.filter(|_| may_make)
            && let Err(error) = self.groups_make(&mut survey, scheme, sources).await
        {
            self.group_failed.set(Some(Instant::now()));
            self.note_problem();
            tracing::warn!(%error, "can't make a group");
        }
        // What fills no group stays as copies
        self.empty_all(&survey).await;
        self.repair_all(&survey).await
    }

    /// Returns what the config says about groups, if there should be any.
    async fn scheme(&self) -> Result<Option<Scheme>, Error> {
        let data = self.cluster.config_get(GROUP_DATA).await.map_err(Error::Cluster)?;
        let parity = self.cluster.config_get(GROUP_PARITY).await.map_err(Error::Cluster)?;
        if parity == 0 {
            return Ok(None);
        }
        Ok(Some(Scheme::new(data.get() as usize, parity as usize)?))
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
