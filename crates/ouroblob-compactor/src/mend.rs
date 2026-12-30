//! When and in which order the data is looked after that was on lost shelves, or is damaged.

use std::collections::BTreeSet;
use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::walk::Aim;

/// When everything was looked at the last time.
#[derive(Debug)]
pub(crate) struct Mended {
    at: Instant,
    /// The shelves that were lost then.
    lost: BTreeSet<ShelfId>,
    /// Those of which all was saved that one more loss could have destroyed.
    saved: BTreeSet<ShelfId>,
    is_done: bool,
}

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Does what goes before all other work. Whatever is less urgent calls this before each
    /// thing that takes a while.
    pub(crate) async fn step(&self) {
        self.pause().await;
        if self.shelves.take_back()
            && let Err(error) = self.survey_take().await
        {
            self.note_problem();
            tracing::warn!(%error, "can't find out what a shelf has that is back");
        }
        if self.is_mend_due() {
            // On the heap, as it would be a part of all other work
            Box::pin(self.mend()).await;
        }
    }

    fn is_mend_due(&self) -> bool {
        let mended = self.mended.borrow();
        mended.as_ref().is_none_or(|last| {
            let wait = if last.is_done { self.options.repair_interval } else { self.options.interval };
            last.at.elapsed() >= wait || self.are_more_lost(&last.lost) || self.has_new_crashes()
        })
    }

    /// Whether shelves were lost since these were.
    pub(crate) fn are_more_lost(&self, lost: &BTreeSet<ShelfId>) -> bool {
        !self.shelves.lost().is_subset(lost)
    }

    /// Looks at all groups and all copies, and repairs them. Starts again when more shelves
    /// get lost, as other data may be in danger then.
    async fn mend(&self) {
        loop {
            let lost = self.shelves.lost();
            let mut saved = self.mended.borrow().as_ref().map(|last| last.saved.clone()).unwrap_or_default();
            self.crashes.is_waiting.set(false);
            let result = self.mend_with(&lost, &mut saved).await;
            if matches!(result, Ok(false)) {
                continue;
            }
            if let Err(error) = &result {
                self.note_problem();
                tracing::warn!(%error, "can't look at all copies");
            }
            // From now on, so that there is time for other work, however long it took
            let is_done = result.is_ok() && !self.crashes.is_waiting.get();
            self.mended.replace(Some(Mended { at: Instant::now(), lost, saved, is_done }));
            return;
        }
    }

    /// Returns whether it got to the end before more shelves were lost.
    async fn mend_with(
        &self,
        lost: &BTreeSet<ShelfId>,
        saved: &mut BTreeSet<ShelfId>,
    ) -> Result<bool, Error> {
        self.survey_take().await?;
        // What the next loss could destroy goes first. Copies take far less time than to
        // restore as much from a group, but what keeps them from it doesn't stop the groups
        let mut urgent = Ok(true);
        if !lost.is_subset(saved) || self.has_crashes() {
            urgent = self.walk(Aim::LastCopies, lost).await;
            if matches!(urgent, Ok(false)) || !self.groups_rescue(lost, true).await {
                return Ok(false);
            }
            if urgent.is_ok() {
                saved.clone_from(lost);
            }
        }
        let walked = self.walk(Aim::All, lost).await;
        if matches!(walked, Ok(false)) || !self.groups_rescue(lost, false).await {
            return Ok(false);
        }
        urgent.and(walked)
    }
}
