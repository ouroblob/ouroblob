//! What can't wait until a long work is done.

use std::time::Duration;
use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Nodes;
use crate::VolumeKey;
use crate::known::Known;
use crate::presence::Presence;

/// How often to look which nodes there are, and what can be deleted.
pub(crate) const PAUSE_EVERY: Duration = Duration::from_secs(5);
/// About how long it may take at most. The rest is for the next time.
const PAUSE_LIMIT: Duration = Duration::from_secs(5);

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Looks which nodes and shelves there are now, and frees the space of what nothing has
    /// used for a while, if that was not done a moment ago. All that takes long calls this
    /// again and again.
    pub(crate) async fn pause(&self) {
        if self.paused.get().is_some_and(|at| at.elapsed() < PAUSE_EVERY) {
            return;
        }
        // Now, too, as others may ask in the meantime
        self.paused.set(Some(Instant::now()));
        if let Err(error) = self.look_around().await {
            self.note_problem();
            tracing::warn!(%error, "can't find out which nodes there are now");
        }
        self.free_due().await;
        self.paused.set(Some(Instant::now()));
    }

    /// Deletes what needs only the last look, and puts off what fails.
    async fn free_due(&self) {
        let start = Instant::now();
        for volume in self.old_volumes() {
            if self.is_due(volume.key) && self.can_ask(volume.key.shelf) {
                self.volume_tend(&volume).await;
            }
            if start.elapsed() >= PAUSE_LIMIT {
                return;
            }
        }
        let groups = self.survey.borrow().all_groups();
        for group in groups {
            if self.is_group_due(&group) && !self.group_tend(&group).await {
                group.data.iter().for_each(|v| {
                    self.known.put_off(VolumeKey { shelf: v.shelf, volume: v.volume });
                });
            }
            if start.elapsed() >= PAUSE_LIMIT {
                return;
            }
        }
    }

    /// Whether a shelf is there, and its node can be expected to answer.
    pub(crate) fn can_ask(&self, shelf: ShelfId) -> bool {
        self.shelves.presence(shelf) == Presence::Here && self.nodes.can_read(shelf)
    }

    fn is_group_due(&self, group: &GroupRecord) -> bool {
        if group.volumes().any(|volume| !self.nodes.can_read(volume.shelf)) {
            return false;
        }
        let is_over = |known| matches!(known, Some(Known::Damaged { is_unused: true, .. }));
        let mut keys = group.data.iter().map(|v| VolumeKey { shelf: v.shelf, volume: v.volume });
        keys.all(|key| self.is_due(key) || is_over(self.known.get(key)))
    }

    /// Whether nothing was used in a volume for so long that nobody reads it any more.
    fn is_due(&self, volume: VolumeKey) -> bool {
        let known = self.known.get(volume);
        matches!(known, Some(Known::Unused { since }) if since.elapsed() >= self.options.delete_delay)
    }
}
