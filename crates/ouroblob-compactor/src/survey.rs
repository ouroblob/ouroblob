//! What is known about the volumes and groups.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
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
use crate::VolumeList;

/// The volumes and groups as they were at some time, and the groups that were made since.
#[derive(Clone, Debug, Default)]
pub(crate) struct Survey {
    /// When it was begun, in milliseconds since 1970.
    pub(crate) began_ms: u64,
    /// Those that nobody has ended properly, and those that their nodes can't read.
    pub(crate) abandoned: BTreeSet<VolumeKey>,
    /// Those that their nodes can't read, also if that is new, and when that was first so.
    pub(crate) unread: HashMap<VolumeKey, Instant>,
    /// Those that got copies since, and may not be in the lists.
    pub(crate) written: HashSet<VolumeKey>,
    /// Those of the shelves that could be asked.
    pub(crate) volumes: BTreeMap<ShelfId, BTreeMap<VolumeKey, VolumeInfo>>,
    pub(crate) groups: BTreeMap<Uuid, Rc<GroupRecord>>,
    /// Whether there are others that can't be read.
    pub(crate) has_unread_groups: bool,
    /// Which group a volume is in.
    pub(crate) grouped: HashMap<VolumeKey, Uuid>,
}

impl Survey {
    pub(crate) fn add_group(&mut self, group: GroupRecord) {
        let keys = group.volumes().map(|volume| VolumeKey { shelf: volume.shelf, volume: volume.volume });
        self.grouped.extend(keys.map(|key| (key, group.id)));
        self.groups.insert(group.id, Rc::new(group));
    }

    pub(crate) fn volume(&self, volume: VolumeKey) -> Option<VolumeInfo> {
        self.volumes.get(&volume.shelf)?.get(&volume).copied()
    }

    /// Whether nobody has ended a volume properly. A node confirms chunks before they are on
    /// disk, so any of them can be missing in it, and nothing in it may tell.
    pub(crate) fn is_abandoned(&self, volume: VolumeKey) -> bool {
        self.abandoned.contains(&volume)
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
        // First, as they would look like lost disks
        for archive in self.again.call(async || self.catalog.archive_list().await).await? {
            self.shelves.add_archive(archive.shelf);
        }
        let mut survey = Survey { began_ms: now_ms(), ..Survey::default() };
        let unread = self.survey.borrow().unread.clone();
        let before: BTreeSet<_> = self.survey.borrow().groups.keys().copied().collect();
        for shelf in self.view().shelves.keys().copied() {
            match self.nodes.volume_list(shelf).await {
                Ok(VolumeList { mut volumes, .. }) => {
                    for volume in volumes.iter_mut().filter(|volume| volume.is_abandoned) {
                        if volume.closed_ms.is_none() {
                            self.note_problem();
                            let since = unread.get(&volume.key).copied().unwrap_or_else(Instant::now);
                            survey.unread.insert(volume.key, since);
                            volume.is_abandoned = since.elapsed() >= SECOND_LOOK;
                            if !volume.is_abandoned {
                                self.has_young.set(true);
                                tracing::warn!(volume = %volume.key, "a node can't read a volume, and is asked again in some minutes");
                                continue;
                            }
                            tracing::warn!(volume = %volume.key, "a node can't read a volume, so what it has is copied or restored from others");
                        }
                        survey.abandoned.insert(volume.key);
                    }
                    let volumes = volumes.into_iter().map(|volume| (volume.key, volume)).collect();
                    survey.volumes.insert(shelf, volumes);
                }
                Err(error) => {
                    survey.unread.extend(unread.iter().filter(|(volume, _)| volume.shelf == shelf));
                    self.note_problem();
                    tracing::warn!(%shelf, %error, "can't list the volumes of a shelf");
                }
            }
        }
        // After the volumes: whoever has made one that is old now has written its group long
        // ago, or never will
        let mut start = None;
        loop {
            let walk = async || self.catalog.group_walk(start.as_deref(), PAGE).await;
            let page = self.again.call(walk).await?;
            for error in page.damaged {
                self.note_problem();
                tracing::error!(%error, "can't read a group, so its volumes stay, and nobody repairs them");
                survey.has_unread_groups = true;
            }
            page.found.into_iter().for_each(|group| survey.add_group(group));
            start = page.next;
            if start.is_none() {
                break;
            }
        }
        // Other tasks may have made groups meanwhile. Their volumes had no names before, so the
        // lists can lack them, and they would look like lost ones
        for group in self.survey.borrow().groups.values().filter(|group| !before.contains(&group.id)) {
            for volume in group.volumes() {
                let key = VolumeKey { shelf: volume.shelf, volume: volume.volume };
                if let Some(volumes) = survey.volumes.get_mut(&key.shelf)
                    && let Some(info) = self.survey.borrow().volume(key)
                {
                    volumes.entry(key).or_insert(info);
                }
            }
            survey.add_group(GroupRecord::clone(group));
        }
        for (shelf, volumes) in &survey.volumes {
            // Those that are gone, and those that are back. Not one that only has the same number
            let is_back = |volume: &VolumeInfo| {
                let group = survey.group_of(volume.key);
                let recorded = group.as_ref().and_then(|group| {
                    group.volumes().find(|other| (other.shelf, other.volume) == (*shelf, volume.key.volume))
                });
                volume.closed_ms.is_some() && recorded.is_none_or(|other| other.length == volume.length)
            };
            self.known.forget_if(*shelf, |key, known| match volumes.get(key) {
                Some(volume) => matches!(known, Known::Damaged { is_lost: true, .. }) && is_back(volume),
                None => !survey.is_grouped(*key),
            });
        }
        self.survey.replace(survey);
        Ok(())
    }
}

/// After how long a node must still not be able to read a volume, before that counts. A disk
/// can have errors for a moment, and then nothing that it has needs new copies.
const SECOND_LOOK: Duration = Duration::from_secs(5 * 60);
/// How many groups are listed at once.
const PAGE: usize = 1000;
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Known {
    /// Nothing in it was used at that time, which was after it had become too old for
    /// anybody to begin to use it.
    Unused {
        /// When.
        since: Instant,
        /// The namespaces of users that were asked, any of which may have lost keys.
        namespaces: BTreeSet<Uuid>,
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
        /// Whether it is only gone. If it comes back, it may be as good as before.
        is_lost: bool,
    },
}

impl Known {
    /// A volume that was just found to be damaged.
    pub(crate) fn damaged() -> Self {
        Self::Damaged { unlisted_since: None, is_unused: false, is_lost: false }
    }
}

/// What was learned about volumes, so that they aren't read again in each round. It is
/// never needed: whoever knows nothing looks again.
#[derive(Debug, Default)]
pub(crate) struct KnownVolumes(RefCell<HashMap<VolumeKey, Known>>);

impl KnownVolumes {
    pub(crate) fn get(&self, volume: VolumeKey) -> Option<Known> {
        self.0.borrow().get(&volume).cloned()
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
        if let Some(Known::Unused { since, .. }) = self.0.borrow_mut().get_mut(&volume) {
            *since = Instant::now();
        }
    }

    pub(crate) fn forget(&self, volume: VolumeKey) {
        self.0.borrow_mut().remove(&volume);
    }

    /// Forgets the volumes of a shelf for which it is so.
    pub(crate) fn forget_if(&self, shelf: ShelfId, is_so: impl Fn(&VolumeKey, &Known) -> bool) {
        self.0.borrow_mut().retain(|key, known| key.shelf != shelf || !is_so(key, known));
    }
}
