//! The namespaces that users keep their keys in, each with an id that no other ever gets.

use std::collections::BTreeSet;

use ouroblob_types::Uuid;

use crate::Error;
use crate::Keys;

/// Finds the keys of users, for those who look whether somebody still needs some data.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Namespaces {
    /// How the keys of a namespace are reached.
    type Keys: Keys;

    /// Returns the ids of all namespaces that keys with data can be in.
    ///
    /// # Errors
    ///
    /// When the store fails, or it can't tell all of them.
    async fn namespace_list(&self) -> Result<Vec<Uuid>, Error>;

    /// Returns the keys of the namespace with this id. Nothing if nobody here knows it. That
    /// doesn't mean that there is no such key.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn namespace_keys(&self, namespace: Uuid) -> Result<Option<Self::Keys>, Error>;

    /// Whether these namespaces have all that shows that they have lost nothing. For that of the
    /// cluster, its guards tell it. One that was [given up](crate::namespace_given_up) has nothing to
    /// lose. Whoever deletes something because no key has it asks this after reading the last
    /// key, once for all.
    ///
    /// # Errors
    ///
    /// When a store fails.
    async fn namespaces_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error>;
}
