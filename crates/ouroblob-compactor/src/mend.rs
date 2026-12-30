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
use crate::VolumeKey;
use crate::walk::Aim;

/// What has lost copies, or may have.
#[derive(Clone, Debug, Default)]
struct Losses {
    shelves: BTreeSet<ShelfId>,
    /// The volumes that a crash has left.
    abandoned: BTreeSet<VolumeKey>,
}

impl Losses {
    fn are_in(&self, others: &Self) -> bool {
        self.shelves.is_subset(&others.shelves) && self.abandoned.is_subset(&others.abandoned)
    }
}

/// When everything was looked at the last time.
#[derive(Debug)]
pub(crate) struct Mended {
    at: Instant,
    /// What was lost then.
    losses: Losses,
    /// Those after which all was saved that one more could have destroyed.
    saved: Losses,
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
            last.at.elapsed() >= wait
                || self.are_more_lost(&last.losses.shelves)
                || !self.survey.borrow().abandoned.is_subset(&last.losses.abandoned)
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
            self.has_young.set(false);
            let mut saved = self.mended.borrow().as_ref().map(|last| last.saved.clone()).unwrap_or_default();
            let surveyed = self.survey_take().await;
            let abandoned = self.survey.borrow().abandoned.clone();
            let losses = Losses { shelves: self.shelves.lost(), abandoned };
            let result = match surveyed {
                Ok(()) => self.mend_with(&losses, &mut saved).await,
                Err(error) => Err(error),
            };
            if matches!(result, Ok(false)) {
                continue;
            }
            if let Err(error) = &result {
                self.note_problem();
                tracing::warn!(%error, "can't look at all copies");
            }
            // From now on, so that there is time for other work, however long it took
            let is_done = result.is_ok() && !self.has_young.get();
            self.mended.replace(Some(Mended { at: Instant::now(), losses, saved, is_done }));
            return;
        }
    }

    /// Returns whether it got to the end before more shelves were lost.
    async fn mend_with(&self, losses: &Losses, saved: &mut Losses) -> Result<bool, Error> {
        let lost = &losses.shelves;
        // What the next loss could destroy goes first. Copies take far less time than to
        // restore as much from a group, but what keeps them from it doesn't stop the groups
        let mut urgent = Ok(true);
        if !losses.are_in(saved) {
            urgent = self.walk(Aim::LastCopies, lost).await;
            if matches!(urgent, Ok(false)) || !self.groups_rescue(lost, true).await {
                return Ok(false);
            }
            if urgent.is_ok() {
                saved.clone_from(losses);
            }
        }
        let walked = self.walk(Aim::All, lost).await;
        if matches!(walked, Ok(false)) || !self.groups_rescue(lost, false).await {
            return Ok(false);
        }
        urgent.and(walked)
    }
}
