//! Records that are only there to be missed. Oxia keeps the records on several shards, and if one
//! of them comes back empty, then everything that it had looks deleted. As the guards are spread
//! over all shards, some of them are gone then, too.

use std::collections::BTreeMap;

use futures_util::future::join_all;
use ouroblob_meta::GUARDS;
use ouroblob_meta::Meta;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::read_record;
use ouroblob_meta::shelf_sequence_keep;
use prost::Message;

use crate::Error;
use crate::RecordCatalog;
use crate::key;

/// How many there are. With 64 shards of the same size, the chance that one has none is less than
/// 1 in 100,000.
const COUNT: usize = 1024;
/// How often to list them until all are there and confirmed. Three times is enough, unless somebody
/// else writes them as well.
const LISTS: usize = 5;

#[derive(Clone, PartialEq, Message)]
struct StoredGuard {
    /// Whether all others were there when this was written. So if one that says so is there, then
    /// none may be missing.
    #[prost(bool, tag = "1")]
    is_confirmed: bool,
}

/// Those that are there, by their keys.
type Found = BTreeMap<String, (RecordVersion, bool)>;

/// What tells whether the store has lost records.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Guards {
    /// Fails if the store has lost records. Whoever deletes something because nothing refers to it
    /// has to ask before looking for that, as the records may come back meanwhile, and again right
    /// before deleting it. The first time, this writes the guards.
    ///
    /// # Errors
    ///
    /// [`Error::RecordsLost`], or when the store fails.
    async fn guards_check(&self) -> Result<(), Error>;

    /// Returns how many guards are lost. Changes nothing.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn guards_lost(&self) -> Result<usize, Error>;

    /// Writes the guards that are lost again, and returns how many. What the store has lost with
    /// them counts as deleted from then on.
    ///
    /// # Errors
    ///
    /// When the store fails. It has to be done again then.
    async fn guards_renew(&self) -> Result<usize, Error>;
}

/// Returns how many are lost. If none is confirmed, then they were never all there.
fn lost(found: &Found) -> usize {
    if found.values().any(|(_, is_confirmed)| *is_confirmed) { COUNT - found.len() } else { 0 }
}

impl<S: Meta + Records> RecordCatalog<S> {
    async fn guards_find(&self) -> Result<Found, Error> {
        let mut found = Found::new();
        for stored in self.store.record_scan(GUARDS, &key::after(GUARDS), COUNT).await? {
            let guard = read_record::<StoredGuard>(&stored.key, &stored.value)?;
            found.insert(stored.key, (stored.version, guard.is_confirmed));
        }
        Ok(found)
    }

    /// Writes those that aren't there, and confirms the others if these are to be confirmed. What
    /// somebody else has changed meanwhile stays.
    async fn guards_write(&self, found: &Found, is_confirmed: bool) -> Result<(), Error> {
        let writes = (0..COUNT).map(|number| async move {
            let key = format!("{GUARDS}{number:04}");
            let expected = match found.get(&key) {
                Some((_, was_confirmed)) if *was_confirmed || !is_confirmed => return Ok(()),
                found => found.map(|(version, _)| *version),
            };
            self.store.record_put(&key, StoredGuard { is_confirmed }.encode_to_vec(), expected).await?;
            Ok(())
        });
        join_all(writes).await.into_iter().collect()
    }
}

impl<S: Meta + Records> Guards for RecordCatalog<S> {
    async fn guards_check(&self) -> Result<(), Error> {
        for _ in 0..LISTS {
            let found = self.guards_find().await?;
            let lost = lost(&found);
            if lost > 0 {
                return Err(Error::RecordsLost { lost, of: COUNT });
            }
            if found.len() == COUNT && found.values().all(|(_, is_confirmed)| *is_confirmed) {
                return Ok(());
            }
            // In two rounds: if this stops in the first one, nobody takes the others for lost
            let are_all_there = found.len() == COUNT;
            if are_all_there {
                // Whoever finds one that is confirmed takes it for lost if it isn't there
                shelf_sequence_keep(&self.store).await?;
            }
            self.guards_write(&found, are_all_there).await?;
        }
        Err(Error::Busy)
    }

    async fn guards_lost(&self) -> Result<usize, Error> {
        Ok(lost(&self.guards_find().await?))
    }

    async fn guards_renew(&self) -> Result<usize, Error> {
        let found = self.guards_find().await?;
        let lost = lost(&found);
        // Also if only that is lost
        shelf_sequence_keep(&self.store).await?;
        if lost > 0 {
            self.guards_write(&found, true).await?;
        }
        Ok(lost)
    }
}

#[cfg(test)]
#[path = "tests/guard.rs"]
mod tests;
