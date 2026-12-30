//! Which copies a crash has taken from the volumes that were written to.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::collections::HashSet;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;
use ouroblob_types::Offset;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeKey;
use crate::fetch::check_data;
use crate::survey::Survey;

/// What is known about the volumes that nobody has ended properly. A node confirms chunks
/// before they are on disk, so some that records list can be missing or damaged.
#[derive(Debug, Default)]
pub(crate) struct Crashes {
    /// The volumes that were looked at.
    seen: RefCell<HashSet<VolumeKey>>,
    /// Those of them that need no other look.
    done: RefCell<HashSet<VolumeKey>>,
    /// The copies that records list, and that aren't there.
    missing: RefCell<HashSet<Offset>>,
    /// Whether some of these must stay until their record is older.
    pub(crate) is_waiting: Cell<bool>,
}

impl Crashes {
    pub(crate) fn is_missing(&self, offset: &Offset) -> bool {
        self.missing.borrow().contains(offset)
    }

    /// Forgets copies that no record lists any more.
    pub(crate) fn forget(&self, offsets: &[Offset]) {
        let mut missing = self.missing.borrow_mut();
        for offset in offsets {
            missing.remove(offset);
        }
    }

    /// Forgets the volumes that aren't there any more.
    pub(crate) fn retain(&self, survey: &Survey) {
        let is_there =
            |key: VolumeKey| survey.volume(key).is_some() || !survey.volumes.contains_key(&key.shelf);
        self.seen.borrow_mut().retain(|key| is_there(*key));
        self.done.borrow_mut().retain(|key| is_there(*key));
        self.missing.borrow_mut().retain(|offset| is_there(VolumeKey::from(*offset)));
    }
}

/// One look at the volumes that a crash has left.
#[derive(Debug, Default)]
pub(crate) struct CrashLook {
    began_ms: u64,
    volumes: BTreeSet<VolumeKey>,
    /// Those with copies that nobody could look at.
    unsure: RefCell<BTreeSet<VolumeKey>>,
    /// The copies that were looked at.
    copies: RefCell<HashSet<Offset>>,
}

impl CrashLook {
    pub(crate) fn is_empty(&self) -> bool {
        self.volumes.is_empty()
    }
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Begins a look at all copies in volumes that a crash has left. That is needed again and
    /// again until nobody can commit anything any more that was written before the crash.
    pub(crate) fn crashes_look(&self) -> CrashLook {
        let (survey, done) = (self.survey.borrow(), self.crashes.done.borrow());
        let volumes = survey.volumes.values().flat_map(|volumes| volumes.values());
        let left = volumes.filter(|volume| volume.is_abandoned && !done.contains(&volume.key));
        let volumes = left.map(|volume| volume.key).collect();
        CrashLook { began_ms: now_ms(), volumes, ..CrashLook::default() }
    }

    /// Whether some volumes that a crash has left need a look.
    pub(crate) fn has_crashes(&self) -> bool {
        !self.crashes_look().is_empty()
    }

    /// Whether some of them had no look at all.
    pub(crate) fn has_new_crashes(&self) -> bool {
        let seen = self.crashes.seen.borrow();
        self.crashes_look().volumes.iter().any(|volume| !seen.contains(volume))
    }

    /// Notes that a look has begun. If it fails, there is another one a while later.
    pub(crate) fn crashes_note_seen(&self, look: &CrashLook) {
        self.crashes.seen.borrow_mut().extend(&look.volumes);
    }

    /// Looks whether the copies of a chunk are there that are in volumes of the look.
    pub(crate) async fn copies_check(&self, look: &CrashLook, chunk: &Chunk) {
        for offset in &chunk.offsets {
            let volume = VolumeKey::from(*offset);
            if !look.volumes.contains(&volume) || !look.copies.borrow_mut().insert(*offset) {
                continue;
            }
            self.rate.take(chunk.length).await;
            let read = self.nodes.chunk_read(*offset, chunk.crc32c).await;
            match read.and_then(|data| check_data(chunk, *offset, data)) {
                Ok(_) => {}
                Err(error @ (Error::Damaged { .. } | Error::OtherChunk { .. })) => {
                    tracing::debug!(%offset, %error, "a crash has taken a copy");
                    self.crashes.missing.borrow_mut().insert(*offset);
                }
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(%offset, %error, "can't look at a copy that a crash may have taken");
                    look.unsure.borrow_mut().insert(volume);
                }
            }
        }
    }

    /// Notes the result of a look that has seen all records.
    pub(crate) fn crashes_note(&self, look: CrashLook) {
        let unsure = look.unsure.into_inner();
        let last = self.options.max_write_time + self.options.settle_time;
        let last_ms = u64::try_from(last.as_millis()).unwrap_or(u64::MAX);
        let survey = self.survey.borrow();
        for key in look.volumes {
            let closed_ms = survey.volume(key).and_then(|volume| volume.closed_ms);
            let is_last = closed_ms.is_some_and(|at| at.saturating_add(last_ms) <= look.began_ms);
            if is_last && !unsure.contains(&key) {
                self.crashes.done.borrow_mut().insert(key);
            }
        }
    }
}
