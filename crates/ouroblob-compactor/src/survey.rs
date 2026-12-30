use std::collections::BTreeMap;
use std::collections::HashMap;
use std::rc::Rc;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;

/// The volumes and groups as they were at some time, and the groups that were made since.
#[derive(Clone, Debug, Default)]
pub(crate) struct Survey {
    /// Those of the shelves that could be asked.
    pub(crate) volumes: BTreeMap<ShelfId, BTreeMap<VolumeKey, VolumeInfo>>,
    pub(crate) groups: BTreeMap<Uuid, Rc<GroupRecord>>,
    /// Which group a volume is in.
    grouped: HashMap<VolumeKey, Uuid>,
}

impl Survey {
    pub(crate) fn add_group(&mut self, group: GroupRecord) {
        let keys = group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume });
        self.grouped.extend(keys.map(|key| (key, group.id)));
        self.groups.insert(group.id, Rc::new(group));
    }

    pub(crate) fn is_grouped(&self, volume: VolumeKey) -> bool {
        self.grouped.contains_key(&volume)
    }

    /// Returns all groups as they are now, for those who change them on the way.
    pub(crate) fn all_groups(&self) -> Vec<Rc<GroupRecord>> {
        self.groups.values().cloned().collect()
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Finds out which volumes and groups there are now. A shelf that fails is left out, but
    /// without the groups nothing can be done.
    pub(crate) async fn survey_take(&self) -> Result<(), Error> {
        let mut survey = Survey::default();
        for shelf in self.view().shelves.keys().copied() {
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
            let is_there = |key: &VolumeKey| volumes.contains_key(key) || survey.is_grouped(*key);
            self.known.retain(*shelf, is_there);
        }
        self.survey.replace(survey);
        Ok(())
    }
}
