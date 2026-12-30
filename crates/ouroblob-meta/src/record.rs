use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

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

/// Where a shelf is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ShelfState {
    /// It has an id, and was never online.
    Registered,
    /// It has or had data: if its disk is empty, the data is gone.
    Active,
    /// It gets no new data and is being emptied.
    Draining,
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
}
