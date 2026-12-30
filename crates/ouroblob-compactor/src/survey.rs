use std::collections::BTreeMap;
use std::collections::HashMap;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Groups;
use ouroblob_meta::Cluster;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;

/// The volumes and groups as they were when a round began, and the groups that were made
/// since.
#[derive(Clone, Debug, Default)]
pub(crate) struct Survey {
    /// Those of the shelves that could be asked.
    pub(crate) volumes: BTreeMap<ShelfId, BTreeMap<VolumeKey, VolumeInfo>>,
    pub(crate) groups: Vec<GroupRecord>,
    /// Which of the groups has a volume, and its number there.
    pub(crate) grouped: HashMap<VolumeKey, (usize, usize)>,
}

impl Survey {
    pub(crate) fn add_group(&mut self, group: GroupRecord) {
        let index = self.groups.len();
        let keys = group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume });
        self.grouped.extend(keys.enumerate().map(|(number, key)| (key, (index, number))));
        self.groups.push(group);
    }
}

impl<C: Catalog + Groups, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Finds out which volumes and groups there are. A shelf that fails is left out, but
    /// without the groups nothing can be done.
    pub(crate) async fn survey(&self, shelves: impl Iterator<Item = ShelfId>) -> Result<Survey, Error> {
        let mut survey = Survey::default();
        for shelf in shelves {
            match self.nodes.volume_list(shelf).await {
                Ok(volumes) => {
                    let volumes = volumes.into_iter().map(|volume| (volume.key, volume)).collect();
                    survey.volumes.insert(shelf, volumes);
                }
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(%shelf, %error, "can't list the volumes of a shelf");
                }
            }
        }
        // After the volumes: whoever has made one that is old now has written its group long
        // ago, or never will
        for group in self.catalog.group_list().await? {
            survey.add_group(group);
        }
        for (shelf, volumes) in &survey.volumes {
            let is_there = |key: &VolumeKey| volumes.contains_key(key) || survey.grouped.contains_key(key);
            self.known.retain(*shelf, is_there);
        }
        Ok(survey)
    }
}
