use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::GroupRecord;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;

/// The volumes and groups as they were at some time, and the groups that were made since.
#[derive(Clone, Debug, Default)]
pub(crate) struct Survey {
    /// When it was begun, in milliseconds since 1970.
    began_ms: u64,
    /// Those that nobody has ended properly.
    pub(crate) abandoned: BTreeSet<VolumeKey>,
    /// Those that got copies since, and may not be in the lists.
    written: HashSet<VolumeKey>,
    /// Those of the shelves that could be asked.
    pub(crate) volumes: BTreeMap<ShelfId, BTreeMap<VolumeKey, VolumeInfo>>,
    pub(crate) groups: BTreeMap<Uuid, Rc<GroupRecord>>,
    /// Which group a volume is in.
    grouped: HashMap<VolumeKey, Uuid>,
}

impl Survey {
    fn add_group(&mut self, group: GroupRecord) {
        let keys = group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume });
        self.grouped.extend(keys.map(|key| (key, group.id)));
        self.groups.insert(group.id, Rc::new(group));
    }

    /// Adds a group that was just made, with its volumes, which are not in the list yet.
    pub(crate) fn add_new_group(&mut self, group: GroupRecord) {
        for (number, volume) in group.volumes().enumerate() {
            let key = VolumeKey { shelf: volume.shelf, volume: volume.volume };
            let kind = if number < group.data.len() { VolumeKind::Data } else { VolumeKind::Parity };
            let info = VolumeInfo {
                key,
                kind,
                length: volume.length,
                closed_ms: Some(group.created_ms),
                is_abandoned: false,
            };
            if let Some(volumes) = self.volumes.get_mut(&key.shelf) {
                volumes.insert(key, info);
            }
        }
        self.add_group(group);
    }

    /// Forgets a group whose volumes are deleted.
    pub(crate) fn group_forget(&mut self, group: Uuid) {
        self.groups.remove(&group);
        self.grouped.retain(|_, id| *id != group);
    }

    pub(crate) fn volume_forget(&mut self, volume: VolumeKey) {
        if let Some(volumes) = self.volumes.get_mut(&volume.shelf) {
            volumes.remove(&volume);
        }
    }

    pub(crate) fn volume(&self, volume: VolumeKey) -> Option<VolumeInfo> {
        self.volumes.get(&volume.shelf)?.get(&volume).copied()
    }

    /// Whether nobody has ended a volume properly. A node confirms chunks before they are on
    /// disk, so any of them can be missing in it, and nothing in it may tell.
    pub(crate) fn is_abandoned(&self, volume: VolumeKey) -> bool {
        self.abandoned.contains(&volume)
    }

    /// Notes that a volume has got a copy, so that it is there.
    pub(crate) fn note_written(&mut self, volume: VolumeKey) {
        self.written.insert(volume);
    }

    /// Whether the volume of a copy isn't on its shelf any more, though that is there. A
    /// record of the time `written_ms` lists it.
    pub(crate) fn is_gone(&self, volume: VolumeKey, written_ms: u64) -> bool {
        let is_listed = self.volumes.get(&volume.shelf).is_none_or(|volumes| volumes.contains_key(&volume));
        // One that was made later is in no list
        !is_listed && written_ms < self.began_ms && !self.written.contains(&volume)
    }

    /// Whether a volume is still there, and in no group.
    pub(crate) fn is_free(&self, volume: VolumeKey) -> bool {
        self.volume(volume).is_some() && !self.is_grouped(volume)
    }

    pub(crate) fn is_grouped(&self, volume: VolumeKey) -> bool {
        self.grouped.contains_key(&volume)
    }

    pub(crate) fn group_of(&self, volume: VolumeKey) -> Option<Rc<GroupRecord>> {
        self.groups.get(self.grouped.get(&volume)?).cloned()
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
        let mut survey = Survey { began_ms: now_ms(), ..Survey::default() };
        for shelf in self.view().shelves.keys().copied() {
            match self.nodes.volume_list(shelf).await {
                Ok(volumes) => {
                    for volume in volumes.iter().filter(|volume| volume.is_abandoned) {
                        survey.abandoned.insert(volume.key);
                        if volume.closed_ms.is_none() {
                            self.note_problem();
                            tracing::warn!(volume = %volume.key, "a node can't read a volume, so what it has is copied or restored from others");
                        }
                    }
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
        for group in self.again.call(async || self.catalog.group_list().await).await? {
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
