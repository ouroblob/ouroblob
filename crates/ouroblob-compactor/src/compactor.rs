use std::cell::Cell;

use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;

use crate::CompactorOptions;
use crate::Nodes;
use crate::Numbers;
use crate::cluster_view::ClusterView;
use crate::known::KnownVolumes;
use crate::rate::Rate;

/// Frees the space of deleted objects.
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
    /// What was done in this round.
    numbers: Cell<Numbers>,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Makes one that has done nothing yet.
    pub fn new(catalog: C, cluster: M, nodes: N, options: CompactorOptions) -> Self {
        let rate = Rate::new(options.max_rate);
        Self {
            catalog,
            cluster,
            nodes,
            options,
            rate,
            known: KnownVolumes::default(),
            numbers: Cell::default(),
        }
    }

    /// Goes through everything once, and returns what it has done.
    ///
    /// # Errors
    ///
    /// When it can't find out which nodes there are.
    pub async fn round(&self) -> Result<Numbers, ouroblob_meta::Error> {
        self.numbers.take();
        let view = ClusterView::read(&self.cluster).await?;
        self.free_all(&view).await;
        Ok(self.numbers.get())
    }

    pub(crate) fn count(&self, change: impl FnOnce(&mut Numbers)) {
        let mut numbers = self.numbers.get();
        change(&mut numbers);
        self.numbers.set(numbers);
    }

    pub(crate) fn note_problem(&self) {
        self.count(|numbers| numbers.problems += 1);
    }
}
