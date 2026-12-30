//! How groups are saved that have lost volumes, or have damaged ones.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_group::Scheme;
use ouroblob_meta::Cluster;
use ouroblob_meta::GROUP_DATA;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::group_make::ATTEMPTS;
use crate::group_source::Source;
use crate::walk::Aim;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Writes anew what is used of the groups that have lost or damaged volumes, first of
    /// those with the fewest volumes left, or only of those that can't lose one more. One
    /// that fails doesn't stop the others, and is tried again later and later. Returns
    /// whether it got to the end before more shelves were lost.
    pub(crate) async fn groups_rescue(&self, shelves: &BTreeSet<ShelfId>, only_last: bool) -> bool {
        let mut damaged = Vec::new();
        let groups = self.survey.borrow().all_groups();
        for group in &groups {
            let lost = self.group_lost(group);
            let least = if only_last { group.parity.len() } else { 1 };
            if lost >= least || (!only_last && self.has_damaged(group)) {
                damaged.push((lost, group.clone()));
            }
        }
        damaged.sort_by_key(|(lost, _)| Reverse(*lost));
        for (lost, group) in damaged {
            self.pause().await;
            if self.are_more_lost(shelves) {
                return false;
            }
            let sources = self.group_sources(&group, true);
            // Without any, it only waits to be deleted
            if sources.is_empty() {
                continue;
            }
            if !self.troubles.may_try(group.id, lost) {
                self.note_problem();
                continue;
            }
            match self.group_rescue(&group, sources).await {
                Ok(true) => self.troubles.forget(group.id),
                failed => {
                    self.troubles.note(group.id, lost, self.options.repair_interval);
                    self.note_problem();
                    let error = failed.err();
                    tracing::error!(group = %group.id, lost, ?error, "can't save all that a group has");
                }
            }
            self.group_tend(&group).await;
            // Or no old group could go before all are rescued, for which there may be no room
            if !only_last
                && self.is_list_due()
                && let Err(error) = self.walk(Aim::List, shelves).await
            {
                self.note_problem();
                tracing::warn!(%error, "can't look at all records");
            }
        }
        true
    }

    /// Moves what is used in these volumes of a group. Returns whether that was all.
    async fn group_rescue(&self, group: &GroupRecord, mut sources: Vec<Source>) -> Result<bool, Error> {
        let mut attempt = 1;
        loop {
            match self.sources_move(sources.iter().cloned().collect()).await {
                // It is another node the next time
                Err(error) if attempt < ATTEMPTS && error.is_of_node() => {}
                Ok(false) if attempt < ATTEMPTS => {
                    let was_read =
                        |volume| sources.iter().any(|old| old.volume == volume && old.restored.is_none());
                    let left = self.group_sources(group, true);
                    if !left.iter().any(|new| new.restored.is_some() && was_read(new.volume)) {
                        return Ok(false);
                    }
                    // One that was read as usual has turned out to be damaged
                    sources = left;
                }
                result => return result,
            }
            attempt += 1;
        }
    }

    async fn sources_move(&self, mut sources: VecDeque<Source>) -> Result<bool, Error> {
        let scheme = self.scheme().await?;
        let mut is_whole = true;
        while !sources.is_empty() {
            let writer = scheme.and_then(|scheme| self.group_begin(scheme, self.limit_for(scheme, &sources)));
            is_whole &= match writer {
                Some(writer) => self.group_make(writer, &mut sources).await?,
                None => {
                    self.note_problem();
                    tracing::warn!("too few nodes for a new group, so its data is stored as copies");
                    self.sources_scatter(&mut sources).await?
                }
            };
        }
        Ok(is_whole)
    }

    /// Returns what the config says about groups, if there should be any.
    pub(crate) async fn scheme(&self) -> Result<Option<Scheme>, Error> {
        let data = self.cluster.config_get(GROUP_DATA).await.map_err(Error::Cluster)?;
        let parity = self.cluster.config_get(GROUP_PARITY).await.map_err(Error::Cluster)?;
        if parity == 0 {
            return Ok(None);
        }
        Ok(Some(Scheme::new(data.get() as usize, parity as usize)?))
    }
}
