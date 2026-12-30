//! What is known about the volumes and groups.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Instant;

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

/// About what the largest chunk takes that there can be.
const MAX_CHUNK: u64 = 9 << 20;

/// How much of a volume is used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    /// How many chunks are used.
    pub(crate) chunks: u64,
    /// What they take in the volume.
    pub(crate) bytes: u64,
    /// What all of its chunks take. The rest of the volume is empty, and would be so in
    /// another one, too.
    pub(crate) all: u64,
    /// Its part of what is used if each chunk is shared by the volumes that have copies.
    pub(crate) unique: u64,
    /// What the largest chunk takes that is used.
    pub(crate) largest: u64,
}

impl Usage {
    /// What is known if nobody can tell.
    pub(crate) fn unknown(length: u64) -> Self {
        Self { chunks: 1, bytes: length, all: length, unique: length, largest: length.min(MAX_CHUNK) }
    }

    /// Whether less than a part of it is used.
    pub(crate) fn is_little(&self, part: f64) -> bool {
        (self.bytes as f64) < part * self.all as f64
    }
}

/// What is known about a volume that nobody writes to any more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Known {
    /// Nothing in it was used at that time, which was after it had become too old for
    /// anybody to begin to use it.
    Unused {
        /// When.
        since: Instant,
    },
    /// Something was used at that time, or nobody could tell.
    Used {
        /// When.
        at: Instant,
        /// How much.
        usage: Usage,
    },
    /// It has something that can't be read, so nobody can say what isn't used. Reading it
    /// again doesn't help, but whoever goes through the whole catalog can find out that
    /// nothing in it is listed.
    Damaged {
        /// When nothing was for the first time, if that is so.
        unlisted_since: Option<Instant>,
        /// Whether nothing was again when the readers had their time.
        is_unused: bool,
    },
}

impl Known {
    /// A volume that was just found to be damaged.
    pub(crate) fn damaged() -> Self {
        Self::Damaged { unlisted_since: None, is_unused: false }
    }
}

/// What was learned about volumes, so that they aren't read again in each round. It is
/// never needed: whoever knows nothing looks again.
#[derive(Debug, Default)]
pub(crate) struct KnownVolumes(RefCell<HashMap<VolumeKey, Known>>);

impl KnownVolumes {
    pub(crate) fn get(&self, volume: VolumeKey) -> Option<Known> {
        self.0.borrow().get(&volume).copied()
    }

    /// Returns the volumes that are damaged.
    pub(crate) fn damaged(&self) -> Vec<VolumeKey> {
        let known = self.0.borrow();
        let damaged = known.iter().filter(|(_, known)| matches!(known, Known::Damaged { .. }));
        damaged.map(|(volume, _)| *volume).collect()
    }

    pub(crate) fn set(&self, volume: VolumeKey, known: Known) {
        self.0.borrow_mut().insert(volume, known);
    }

    /// Lets a volume that nothing uses wait once more.
    pub(crate) fn put_off(&self, volume: VolumeKey) {
        if let Some(Known::Unused { since }) = self.0.borrow_mut().get_mut(&volume) {
            *since = Instant::now();
        }
    }

    pub(crate) fn forget(&self, volume: VolumeKey) {
        self.0.borrow_mut().remove(&volume);
    }

    /// Forgets the volumes of a shelf that aren't there any more.
    pub(crate) fn retain(&self, shelf: ShelfId, is_there: impl Fn(&VolumeKey) -> bool) {
        self.0.borrow_mut().retain(|key, _| key.shelf != shelf || is_there(key));
    }
}
