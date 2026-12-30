use ouroblob_types::Uuid;

use crate::Error;
use crate::NewShelf;
use crate::ShelfRecord;
use crate::ShelfState;

/// The cluster state, as a node sees it.
///
/// A value stays on the thread that made it.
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

    /// Changes the state of a registered shelf, and nothing else of it.
    ///
    /// # Errors
    ///
    /// When there is no such shelf, or the store fails.
    async fn set_shelf_state(&self, uuid: Uuid, state: ShelfState) -> Result<(), Error>;
}

#[cfg(test)]
#[path = "tests/meta.rs"]
pub(crate) mod tests;
