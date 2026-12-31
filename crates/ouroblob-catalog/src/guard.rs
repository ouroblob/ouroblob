//! Records that are only there to be missed. Oxia keeps the records on several shards, and if one
//! of them comes back empty, then everything that it had looks deleted. As the guards are spread
//! over all shards, some of them are gone then, too.

use std::borrow::Cow;
use std::collections::BTreeMap;

use futures_util::future::join_all;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::EVEN_GUARDS;
use ouroblob_meta::GUARD_COUNT;
use ouroblob_meta::GUARDS;
use ouroblob_meta::Meta;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::guard_keys;
use ouroblob_meta::read_record;
use ouroblob_meta::shelf_sequence_keep;
use prost::Message;

use crate::Error;
use crate::RecordCatalog;
use crate::key;

/// How often to list them until all are there and confirmed. Three times is enough, unless somebody
/// else writes them as well.
const LISTS: usize = 5;
/// The first format in which the guards are spread evenly.
const EVEN_FORMAT: u32 = 3;

#[derive(Clone, PartialEq, Message)]
struct StoredGuard {
    /// Whether all others were there when this was written. So if one that says so is there, then
    /// none may be missing.
    #[prost(bool, tag = "1")]
    is_confirmed: bool,
}

/// Those that are there, by their keys.
type Found = BTreeMap<String, (RecordVersion, bool)>;

/// Which guards there are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Those of 0.2.0, which are spread by chance.
    Old,
    /// Those since 0.3.0, which are spread evenly. Until they are confirmed, the others count.
    Even,
}

impl Kind {
    fn start(self) -> &'static str {
        match self {
            Self::Old => GUARDS,
            Self::Even => EVEN_GUARDS,
        }
    }

    fn keys(self) -> Cow<'static, [String]> {
        match self {
            Self::Old => (0..GUARD_COUNT).map(|number| format!("{GUARDS}{number:04}")).collect(),
            Self::Even => guard_keys().into(),
        }
    }
}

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

    /// Writes the guards that are lost again, and the last number of a shelf, and returns how many of
    /// these were missing. What the store has lost with
    /// them counts as deleted from then on.
    ///
    /// # Errors
    ///
    /// When the store fails. It has to be done again then.
    async fn guards_renew(&self) -> Result<usize, Error>;
}

/// Whether the guards of a kind were ever all there.
fn were_whole(found: &Found) -> bool {
    found.values().any(|(_, is_confirmed)| *is_confirmed)
}

/// Returns how many are lost.
fn lost(kind: Kind, found: &Found) -> usize {
    if !were_whole(found) {
        return 0;
    }
    kind.keys().iter().filter(|key| !found.contains_key(*key)).count()
}

impl<S: Meta + Records> RecordCatalog<S> {
    async fn guards_find(&self, kind: Kind) -> Result<Found, Error> {
        let mut found = Found::new();
        let start = kind.start();
        for stored in self.store.record_scan(start, &key::after(start), usize::MAX).await? {
            let guard = read_record::<StoredGuard>(&stored.key, &stored.value)?;
            found.insert(stored.key, (stored.version, guard.is_confirmed));
        }
        Ok(found)
    }

    /// Returns the guards that count now.
    async fn guards_now(&self) -> Result<(Kind, Found), Error> {
        let found = self.guards_find(Kind::Even).await?;
        if were_whole(&found) {
            return Ok((Kind::Even, found));
        }
        Ok((Kind::Old, self.guards_find(Kind::Old).await?))
    }

    /// Writes those that aren't there, and confirms the others if these are to be confirmed. What
    /// somebody else has changed meanwhile stays.
    async fn guards_write(&self, kind: Kind, found: &Found, is_confirmed: bool) -> Result<(), Error> {
        let keys = kind.keys();
        let writes = keys.iter().map(|key| async move {
            let expected = match found.get(key) {
                Some((_, was_confirmed)) if *was_confirmed || !is_confirmed => return Ok(()),
                found => found.map(|(version, _)| *version),
            };
            self.store.record_put(key, StoredGuard { is_confirmed }.encode_to_vec(), expected).await?;
            Ok(())
        });
        join_all(writes).await.into_iter().collect()
    }
}

impl<S: Meta + Records> Guards for RecordCatalog<S> {
    async fn guards_check(&self) -> Result<(), Error> {
        // Older versions only know the old ones
        let wanted = match self.store.config_get(CLUSTER_FORMAT).await? {
            ..EVEN_FORMAT => Kind::Old,
            _ => Kind::Even,
        };
        for _ in 0..LISTS {
            let (kind, found) = self.guards_now().await?;
            let lost = lost(kind, &found);
            if lost > 0 {
                return Err(Error::RecordsLost { lost, of: kind.keys().len() });
            }
            let found = if kind == wanted { found } else { self.guards_find(wanted).await? };
            let are_all_there = wanted.keys().iter().all(|key| found.contains_key(key));
            if are_all_there && found.values().all(|(_, is_confirmed)| *is_confirmed) {
                return Ok(());
            }
            // In two rounds: if this stops in the first one, nobody takes the others for lost
            if are_all_there {
                // Whoever finds one that is confirmed takes it for lost if it isn't there
                shelf_sequence_keep(&self.store).await?;
            }
            self.guards_write(wanted, &found, are_all_there).await?;
        }
        Err(Error::Busy)
    }

    async fn guards_lost(&self) -> Result<usize, Error> {
        let (kind, found) = self.guards_now().await?;
        Ok(lost(kind, &found))
    }

    async fn guards_renew(&self) -> Result<usize, Error> {
        let (kind, found) = self.guards_now().await?;
        let lost = lost(kind, &found);
        // Also if only that is lost
        let is_missing = shelf_sequence_keep(&self.store).await?;
        if lost > 0 {
            self.guards_write(kind, &found, true).await?;
        }
        Ok(lost + usize::from(is_missing))
    }
}

#[cfg(test)]
#[path = "tests/guard.rs"]
mod tests;
