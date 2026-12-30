use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::CompactorStats;
use crate::ConfigKey;
use crate::ConfigValue;
use crate::Error;
use crate::NewShelf;
use crate::NodeRecord;
use crate::NodeStats;
use crate::RecordVersion;
use crate::ShelfRecord;
use crate::ShelfState;
use crate::ShelfStats;

/// Whether this process had already claimed what it claims.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Claim {
    /// It has it only now: for the first time, or again after the last claim
    /// was lost, and the stats with it.
    New,
    /// It still had it.
    Kept,
}

/// The cluster state, as a node sees it.
///
/// What a process claims is its own until it ends or loses its connection to
/// the store for too long. A value stays on the thread that made it.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Meta {
    /// Returns the shelf with the uuid. A new one gets the next id first.
    ///
    /// What is registered already is not changed by `shelf`. Trying again
    /// after an error is safe.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_register(&self, shelf: NewShelf) -> Result<ShelfRecord, Error>;

    /// Returns the shelf with the uuid, if it is registered. What another process has just
    /// changed may be missing.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error>;

    /// Like [`shelf_find`](Self::shelf_find), but always asks the store.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_find_fresh(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error>;

    /// Returns all shelves that were ever registered, in the order of their ids, and which
    /// write each record is from. It always asks the store.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn shelf_records(&self) -> Result<Vec<(ShelfRecord, RecordVersion)>, Error>;

    /// Changes the state of a registered shelf from `from` to `to`, and nothing
    /// else of it. If it is `to` already, that is fine, so trying again after an
    /// error is safe.
    ///
    /// # Errors
    ///
    /// When there is no such shelf, it is in another state, or the store fails.
    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error>;

    /// Changes the state of a registered shelf, and nothing else of it, but only if nobody has
    /// written its record since `version`. Then the state wasn't another one in between either,
    /// which [`shelf_set_state`](Self::shelf_set_state) can't tell. Returns whether it was so.
    /// If a reply gets lost, it may be done although this says no.
    ///
    /// # Errors
    ///
    /// When there is no such shelf, or the store fails.
    async fn shelf_replace_state(
        &self,
        uuid: Uuid,
        version: RecordVersion,
        to: ShelfState,
    ) -> Result<bool, Error>;

    /// Says that `node`, which is this process, has the shelf. Doing it again
    /// changes nothing, unless the claim was lost.
    ///
    /// # Errors
    ///
    /// When another process has claimed it, or the store fails.
    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error>;

    /// Says how a shelf is doing that this process has claimed. It goes away
    /// with the claim.
    ///
    /// # Errors
    ///
    /// When this process doesn't have the shelf (any more), or the store fails.
    async fn shelf_report(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error>;

    /// Gives up the claim of a shelf, and what was reported about it. If this
    /// process doesn't have it (any more), nothing changes, so trying again after
    /// an error is safe.
    ///
    /// Nothing else may be done with the shelf until this returns: a claim or a
    /// report at the same time may stay or go.
    ///
    /// # Errors
    ///
    /// When the store fails. The claim may be gone all the same.
    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error>;

    /// Returns the shelves that this process has claimed. A claim whose answer never came
    /// is among them once it has arrived, which can be long after others gave it up.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn shelf_claims(&self) -> Result<Vec<ShelfId>, Error>;

    /// Says that this process is `node`. Doing it again changes nothing,
    /// unless the claim was lost.
    ///
    /// # Errors
    ///
    /// When another process has claimed the id, or the store fails.
    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error>;

    /// Says how much room the node has that this process has claimed. It goes
    /// away with the claim.
    ///
    /// # Errors
    ///
    /// When this process doesn't have the node (any more), or the store fails.
    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error>;

    /// Says that this process is the one that frees space and repairs copies. Doing it
    /// again changes nothing, unless the claim was lost.
    ///
    /// # Errors
    ///
    /// When another process is, or the store fails.
    async fn compactor_claim(&self) -> Result<Claim, Error>;

    /// Says what this process has found out as the compactor. It stays when this one ends.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn compactor_report(&self, stats: CompactorStats) -> Result<(), Error>;

    /// Returns a config of the cluster, or its default if nobody has set it.
    ///
    /// # Errors
    ///
    /// When the store fails, or the value has the wrong form.
    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error>;

    /// Changes a config for the whole cluster.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error>;

    /// Gives up everything that this process has claimed. It is the last thing
    /// that a process does.
    ///
    /// # Errors
    ///
    /// When the store can't be told. The claims then go away as after a crash.
    async fn close(&self) -> Result<(), Error>;
}

#[cfg(test)]
#[path = "tests/meta.rs"]
pub(crate) mod tests;
