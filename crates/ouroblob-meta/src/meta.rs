use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Error;
use crate::NewShelf;
use crate::NodeRecord;
use crate::NodeStats;
use crate::Setting;
use crate::SettingValue;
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
    async fn register_shelf(&self, shelf: NewShelf) -> Result<ShelfRecord, Error>;

    /// Returns the shelf with the uuid, if it is registered.
    ///
    /// # Errors
    ///
    /// When the store fails or has a damaged record.
    async fn find_shelf(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error>;

    /// Changes the state of a registered shelf from `from` to `to`, and nothing
    /// else of it. If it is `to` already, that is fine, so trying again after an
    /// error is safe.
    ///
    /// # Errors
    ///
    /// When there is no such shelf, it is in another state, or the store fails.
    async fn set_shelf_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error>;

    /// Says that `node`, which is this process, has the shelf. Doing it again
    /// changes nothing, unless the claim was lost.
    ///
    /// # Errors
    ///
    /// When another process has claimed it, or the store fails.
    async fn claim_shelf(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error>;

    /// Says that this process is `node`. Doing it again changes nothing,
    /// unless the claim was lost.
    ///
    /// # Errors
    ///
    /// When another process has claimed the id, or the store fails.
    async fn claim_node(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error>;

    /// Says how a shelf is doing that this process has claimed. It goes away
    /// with the claim.
    ///
    /// # Errors
    ///
    /// When this process doesn't have the shelf (any more), or the store fails.
    async fn report_shelf(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error>;

    /// Says how much room the node has that this process has claimed. It goes
    /// away with the claim.
    ///
    /// # Errors
    ///
    /// When this process doesn't have the node (any more), or the store fails.
    async fn report_node(&self, node: NodeId, stats: NodeStats) -> Result<(), Error>;

    /// Returns a setting of the cluster, or its default if nobody has set it.
    ///
    /// # Errors
    ///
    /// When the store fails, or the value has the wrong form.
    async fn setting<T: SettingValue>(&self, setting: Setting<T>) -> Result<T, Error>;

    /// Writes the default of every setting that nobody has set, so that people
    /// can see and change it. Doing it again changes nothing.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn init(&self) -> Result<(), Error>;

    /// Changes a setting for the whole cluster.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn set_setting<T: SettingValue>(&self, setting: Setting<T>, value: T) -> Result<(), Error>;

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
