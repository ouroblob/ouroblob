use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::Error;
use crate::RecordVersion;

/// What a node knows about a shelf when it registers it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewShelf {
    /// The UUID of its file system.
    pub uuid: Uuid,
    /// The kind of disk.
    pub disk: Disk,
    /// The zone of the node.
    pub zone: String,
    /// The size of the file system.
    pub capacity_bytes: u64,
    /// For people: the type of the file system, such as `ext4`.
    pub filesystem: String,
    /// For people: the name of the device, such as `vda2`.
    pub device: String,
    /// For people: the serial number of the disk, or empty.
    pub serial: String,
}

/// A registered shelf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShelfRecord {
    /// The id it got when it was registered, which it keeps for good.
    pub id: ShelfId,
    /// What may be done with it.
    pub state: ShelfState,
    /// When it was registered, in milliseconds since 1970.
    pub created_ms: u64,
    /// What the node said about it.
    pub shelf: NewShelf,
}

/// All registered shelves, as far as their records can be read.
#[derive(Debug, Default)]
pub struct ShelfRecords {
    /// In the order of their ids, and which write each record is from.
    pub found: Vec<(ShelfRecord, RecordVersion)>,
    /// Why each of the others can't be read. Nobody knows where these shelves are, or whether
    /// they should become empty.
    pub damaged: Vec<Error>,
}

/// Where a shelf is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShelfState {
    /// It has an id, and was never online.
    Registered,
    /// It has or had data: if its disk is empty, the data is gone.
    Active,
    /// It gets no new data and is being emptied.
    Draining,
    /// It is empty: nothing refers to it any more, so its disk can be taken away. Only a cluster
    /// with format 2 has such shelves.
    Drained,
    /// It is gone. Its id stays taken.
    Removed,
}

/// A live node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeRecord {
    /// Where users reach it, such as `10.0.0.5:7000`. Empty without a service.
    pub data_address: String,
    /// Where other nodes reach it. Empty without a service.
    pub replica_address: String,
    /// The zone it is in.
    pub zone: String,
    /// The version it runs.
    pub version: String,
    /// When its process started, in milliseconds since 1970.
    pub started_ms: u64,
    /// The highest [`FORMAT`](crate::FORMAT) that it knows.
    pub format: u32,
}

/// How much room a node has, by the kind of disk. Its shelves have the details.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeStats {
    /// Of its shelves on solid state disks.
    pub ssd: DiskStats,
    /// Of its shelves on hard disks.
    pub hdd: DiskStats,
}

/// How much room the shelves of a node on one kind of disk have.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskStats {
    /// The number of shelves.
    pub shelves: u32,
    /// How many of them take new data of users.
    pub writable: u32,
    /// The size of the file systems of all that work, also of those that are full.
    pub total_bytes: u64,
    /// What is still free in them. On those that are full, only what frees space may use it.
    pub free_bytes: u64,
}

/// What the compactor has found out about the copies of all data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactorStats {
    /// When it last looked at all of them, in milliseconds since 1970.
    pub checked_ms: u64,
    /// How many chunks have fewer copies than they should, as there are too few nodes with room.
    pub chunks_short: u64,
    /// How many chunks could not be repaired, such as those that nobody can read.
    pub chunks_failed: u64,
    /// How many records could not be read, so that nobody looks after their data.
    pub records_unread: u64,
    /// Whether old data stays as copies, since a lost zone would destroy it in groups.
    pub keeps_copies: bool,
    /// Whether the clocks of the cluster are apart, so that nothing old is deleted.
    pub clocks_apart: bool,
    /// How many chunks have several copies on one node, as one of its disks came from another.
    pub chunks_sharing: u64,
    /// The same for groups with several volumes on one node.
    pub groups_sharing: u64,
    /// How many groups lack a volume, or should leave a shelf, and wait for one more node.
    pub groups_waiting: u64,
}

/// How a shelf is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShelfStats {
    /// Whether it can be used.
    pub status: ShelfStatus,
    /// The size of its file system.
    pub total_bytes: u64,
    /// What is still free in it.
    pub free_bytes: u64,
    /// The number of its volumes.
    pub volumes: u64,
}

/// Whether a shelf can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShelfStatus {
    /// It can be read and written.
    Online,
    /// It has no space for new data.
    Full,
    /// Its disk has errors.
    Failing,
}
