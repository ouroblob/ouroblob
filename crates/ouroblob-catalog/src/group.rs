use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::Error;
use crate::Read;
use crate::WalkPage;

/// Volumes that are on a node each, and of which some can be restored from the others.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupRecord {
    /// Tells it from other groups.
    pub id: Uuid,
    /// When it was made, in milliseconds since 1970.
    pub created_ms: u64,
    /// The volumes with chunks, in the order of their numbers in the group.
    pub data: Vec<GroupVolume>,
    /// The volumes with parity, whose numbers go on after those.
    pub parity: Vec<GroupVolume>,
}

/// A volume of a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupVolume {
    /// The shelf that has it.
    pub shelf: ShelfId,
    /// Its id in the shelf.
    pub volume: VolumeId,
    /// The length of its file.
    pub length: u64,
}

impl GroupRecord {
    /// Returns all volumes, in the order of their numbers.
    pub fn volumes(&self) -> impl Iterator<Item = &GroupVolume> {
        self.data.iter().chain(&self.parity)
    }

    /// Returns the number that a volume has in the group.
    pub fn number_of(&self, shelf: ShelfId, volume: VolumeId) -> Option<usize> {
        self.volumes().position(|other| (other.shelf, other.volume) == (shelf, volume))
    }
}

/// The groups of volumes.
#[allow(async_fn_in_trait, reason = "it is used on one thread, so its futures need no Send")]
pub trait Groups {
    /// Writes a group, whose volumes must be in no other one. Whoever has a chunk in one
    /// of them can find it from then on. Doing it again changes nothing, and finishes one
    /// that was stopped halfway.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn group_create(&self, group: &GroupRecord) -> Result<(), Error>;

    /// Returns the group that has a volume, if one has.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn group_find(
        &self,
        shelf: ShelfId,
        volume: VolumeId,
        read: Read,
    ) -> Result<Option<GroupRecord>, Error>;

    /// Returns all groups.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn group_list(&self) -> Result<Vec<GroupRecord>, Error>;

    /// Returns up to `limit` groups, from where the last page says. Unlike
    /// [`Self::group_list`], it goes on after a record that can't be read.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn group_walk(&self, start: Option<&str>, limit: usize) -> Result<WalkPage<GroupRecord>, Error>;

    /// Deletes a group, but not its volumes. If it is gone already, that is fine.
    ///
    /// # Errors
    ///
    /// When the store fails.
    async fn group_delete(&self, group: Uuid) -> Result<(), Error>;
}
