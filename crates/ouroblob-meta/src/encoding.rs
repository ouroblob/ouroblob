//! The values of the records, in protobuf. The numbers of the fields and of
//! the enum values are stored, so they must never change.

use bytes::Bytes;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use prost::Message;

use crate::CompactorStats;
use crate::DiskStats;
use crate::Error;
use crate::NewShelf;
use crate::Node;
use crate::NodeRecord;
use crate::NodeStats;
use crate::ShelfRecord;
use crate::ShelfState;
use crate::ShelfStats;
use crate::ShelfStatus;
use crate::StoredRecord;
use crate::format::DRAINED_FORMAT;
use crate::format::FORMAT;
use crate::format::keep_unknown;
use crate::format::read_record;
use crate::format::with_format;
use crate::key;

#[derive(Clone, PartialEq, Message)]
struct ShelfSequence {
    #[prost(uint64, tag = "1")]
    last: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Shelf {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(enumeration = "DiskValue", tag = "2")]
    disk: i32,
    #[prost(enumeration = "StateValue", tag = "3")]
    state: i32,
    #[prost(string, tag = "4")]
    zone: String,
    #[prost(uint64, tag = "5")]
    capacity_bytes: u64,
    #[prost(uint64, tag = "6")]
    created_ms: u64,
    #[prost(string, tag = "7")]
    filesystem: String,
    #[prost(string, tag = "8")]
    device: String,
    #[prost(string, tag = "9")]
    serial: String,
}

#[derive(Clone, PartialEq, Message)]
struct ShelfOnline {
    #[prost(uint64, tag = "1")]
    node: u64,
}

#[derive(Clone, PartialEq, Message)]
struct NodeOnline {
    #[prost(string, tag = "1")]
    data_address: String,
    #[prost(string, tag = "2")]
    replica_address: String,
    #[prost(string, tag = "3")]
    zone: String,
    #[prost(string, tag = "4")]
    version: String,
    #[prost(uint64, tag = "5")]
    started_ms: u64,
    /// Missing in 0.1.0, which knows only the first one.
    #[prost(uint32, optional, tag = "6")]
    format: Option<u32>,
}

/// 0.1.0 writes nothing.
#[derive(Clone, PartialEq, Message)]
struct CompactorOnline {
    #[prost(uint32, tag = "1")]
    format: u32,
}

#[derive(Clone, PartialEq, Message)]
struct NodeOnlineStats {
    #[prost(message, optional, tag = "1")]
    ssd: Option<Room>,
    #[prost(message, optional, tag = "2")]
    hdd: Option<Room>,
}

#[derive(Clone, PartialEq, Message)]
struct Room {
    #[prost(uint32, tag = "1")]
    shelves: u32,
    #[prost(uint32, tag = "2")]
    writable: u32,
    #[prost(uint64, tag = "3")]
    total_bytes: u64,
    #[prost(uint64, tag = "4")]
    free_bytes: u64,
}

#[derive(Clone, PartialEq, Message)]
struct ShelfOnlineStats {
    #[prost(enumeration = "StatusValue", tag = "1")]
    status: i32,
    #[prost(uint64, tag = "2")]
    total_bytes: u64,
    #[prost(uint64, tag = "3")]
    free_bytes: u64,
    #[prost(uint64, tag = "4")]
    volumes: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Compaction {
    #[prost(uint64, tag = "1")]
    checked_ms: u64,
    #[prost(uint64, tag = "2")]
    chunks_short: u64,
    #[prost(uint64, tag = "3")]
    chunks_failed: u64,
    #[prost(uint64, tag = "4")]
    records_unread: u64,
    #[prost(bool, tag = "5")]
    keeps_copies: bool,
    #[prost(bool, tag = "6")]
    clocks_apart: bool,
    #[prost(uint64, tag = "7")]
    chunks_sharing: u64,
    #[prost(uint64, tag = "8")]
    groups_sharing: u64,
    #[prost(uint64, tag = "9")]
    groups_waiting: u64,
}

/// Declares the stored numbers of an enum. 0 means that it is not set.
macro_rules! stored_enum {
    ($stored:ident for $public:ident, $what:literal, { $($name:ident = $number:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
        #[repr(i32)]
        enum $stored {
            Unset = 0,
            $($name = $number,)+
        }

        impl $stored {
            fn number(value: $public) -> i32 {
                match value {
                    $($public::$name => Self::$name as i32,)+
                }
            }

            fn read(key: &str, number: i32) -> Result<$public, Error> {
                match Self::try_from(number) {
                    $(Ok(Self::$name) => Ok($public::$name),)+
                    Ok(Self::Unset) => Err(invalid(key, concat!($what, " is not set"))),
                    Err(_) => Err(invalid(key, format!(concat!("unknown ", $what, " {}"), number))),
                }
            }
        }
    };
}

stored_enum!(DiskValue for Disk, "disk type", { Ssd = 1, Hdd = 2 });
stored_enum!(StateValue for ShelfState, "shelf state", {
    Registered = 1,
    Active = 2,
    Draining = 3,
    Removed = 4,
    Drained = 5,
});
stored_enum!(StatusValue for ShelfStatus, "shelf status", { Online = 1, Full = 2, Failing = 3 });

pub(crate) fn invalid(key: &str, reason: impl Into<String>) -> Error {
    Error::Invalid { key: key.to_owned(), reason: reason.into() }
}

/// Reads an id. They start at 1, so 0 means that it is missing.
fn id(key: &str, what: &str, id: u64) -> Result<u64, Error> {
    if id == 0 { Err(invalid(key, format!("{what} is not set"))) } else { Ok(id) }
}

pub(crate) fn encode_sequence(last: ShelfId) -> Vec<u8> {
    ShelfSequence { last: last.get() }.encode_to_vec()
}

/// Returns the id after the last one that was given out. There is no value
/// before the first one.
pub(crate) fn next_shelf_id(key: &str, value: Option<&[u8]>) -> Result<ShelfId, Error> {
    let last = match value {
        Some(value) => id(key, "last id", read_record::<ShelfSequence>(key, value)?.last)?,
        None => 0,
    };
    last.checked_add(1).map(ShelfId::new).ok_or_else(|| invalid(key, "no ids are left"))
}

/// Returns the record that takes the place of `old`, which is empty if there is none.
pub(crate) fn encode_shelf(record: &ShelfRecord, old: &[u8]) -> Vec<u8> {
    let shelf = &record.shelf;
    let value = Shelf {
        id: record.id.get(),
        disk: DiskValue::number(shelf.disk),
        state: StateValue::number(record.state),
        zone: shelf.zone.clone(),
        capacity_bytes: shelf.capacity_bytes,
        created_ms: record.created_ms,
        filesystem: shelf.filesystem.clone(),
        device: shelf.device.clone(),
        serial: shelf.serial.clone(),
    };
    let value = keep_unknown::<Shelf>(value.encode_to_vec(), old);
    if record.state == ShelfState::Drained { with_format(value, DRAINED_FORMAT) } else { value }
}

/// Reads a shelf together with its UUID, which only the key has.
pub(crate) fn decode_shelf_record(key: &str, value: &[u8]) -> Result<ShelfRecord, Error> {
    let uuid = key::registered_shelf(key).ok_or_else(|| invalid(key, "it is not the key of a shelf"))?;
    decode_shelf(key, uuid, value)
}

/// Reads a shelf. Its UUID is in the key only.
pub(crate) fn decode_shelf(key: &str, uuid: Uuid, value: &[u8]) -> Result<ShelfRecord, Error> {
    let shelf: Shelf = read_record(key, value)?;
    Ok(ShelfRecord {
        id: ShelfId::new(id(key, "shelf id", shelf.id)?),
        state: StateValue::read(key, shelf.state)?,
        created_ms: shelf.created_ms,
        shelf: NewShelf {
            uuid,
            disk: DiskValue::read(key, shelf.disk)?,
            zone: shelf.zone,
            capacity_bytes: shelf.capacity_bytes,
            filesystem: shelf.filesystem,
            device: shelf.device,
            serial: shelf.serial,
        },
    })
}

pub(crate) fn encode_shelf_online(node: NodeId) -> Vec<u8> {
    ShelfOnline { node: node.get() }.encode_to_vec()
}

pub(crate) fn decode_shelf_online(key: &str, value: &[u8]) -> Result<NodeId, Error> {
    let online: ShelfOnline = read_record(key, value)?;
    Ok(NodeId::new(id(key, "node id", online.node)?))
}

/// Reads which node has each shelf. Between them are their stats.
pub(crate) fn decode_shelves_online(records: &[StoredRecord]) -> Result<Vec<(ShelfId, NodeId)>, Error> {
    let online = records.iter().filter_map(|record| Some((key::online_shelf(&record.key)?, record)));
    online.map(|(shelf, record)| Ok((shelf, decode_shelf_online(&record.key, &record.value)?))).collect()
}

pub(crate) fn encode_node(record: NodeRecord) -> Vec<u8> {
    NodeOnline {
        data_address: record.data_address,
        replica_address: record.replica_address,
        zone: record.zone,
        version: record.version,
        started_ms: record.started_ms,
        format: Some(record.format),
    }
    .encode_to_vec()
}

pub(crate) fn encode_compactor() -> Vec<u8> {
    CompactorOnline { format: FORMAT }.encode_to_vec()
}

/// Reads the highest format that the compactor knows.
#[cfg(any(test, not(compio_sim)))]
pub(crate) fn decode_compactor(key: &str, value: &[u8]) -> Result<u32, Error> {
    Ok(read_record::<CompactorOnline>(key, value)?.format.max(1))
}

pub(crate) fn encode_node_stats(stats: NodeStats) -> Vec<u8> {
    let room = |stats: DiskStats| {
        Some(Room {
            shelves: stats.shelves,
            writable: stats.writable,
            total_bytes: stats.total_bytes,
            free_bytes: stats.free_bytes,
        })
    };
    NodeOnlineStats { ssd: room(stats.ssd), hdd: room(stats.hdd) }.encode_to_vec()
}

pub(crate) fn encode_shelf_stats(stats: ShelfStats) -> Vec<u8> {
    ShelfOnlineStats {
        status: StatusValue::number(stats.status),
        total_bytes: stats.total_bytes,
        free_bytes: stats.free_bytes,
        volumes: stats.volumes,
    }
    .encode_to_vec()
}

pub(crate) fn encode_compactor_stats(stats: CompactorStats) -> Vec<u8> {
    Compaction {
        checked_ms: stats.checked_ms,
        chunks_short: stats.chunks_short,
        chunks_failed: stats.chunks_failed,
        records_unread: stats.records_unread,
        keeps_copies: stats.keeps_copies,
        clocks_apart: stats.clocks_apart,
        chunks_sharing: stats.chunks_sharing,
        groups_sharing: stats.groups_sharing,
        groups_waiting: stats.groups_waiting,
    }
    .encode_to_vec()
}

pub(crate) fn decode_compactor_stats(key: &str, value: &[u8]) -> Result<CompactorStats, Error> {
    let found: Compaction = read_record(key, value)?;
    Ok(CompactorStats {
        checked_ms: found.checked_ms,
        chunks_short: found.chunks_short,
        chunks_failed: found.chunks_failed,
        records_unread: found.records_unread,
        keeps_copies: found.keeps_copies,
        clocks_apart: found.clocks_apart,
        chunks_sharing: found.chunks_sharing,
        groups_sharing: found.groups_sharing,
        groups_waiting: found.groups_waiting,
    })
}

pub(crate) fn decode_shelf_stats(key: &str, value: &[u8]) -> Result<ShelfStats, Error> {
    let stats: ShelfOnlineStats = read_record(key, value)?;
    Ok(ShelfStats {
        status: StatusValue::read(key, stats.status)?,
        total_bytes: stats.total_bytes,
        free_bytes: stats.free_bytes,
        volumes: stats.volumes,
    })
}

/// Reads how each shelf is that a node has.
pub(crate) fn decode_shelves_stats(records: &[StoredRecord]) -> Result<Vec<(ShelfId, ShelfStats)>, Error> {
    let stats = records.iter().filter_map(|record| {
        let shelf = record.key.strip_suffix(":stats").and_then(key::online_shelf)?;
        Some((shelf, record))
    });
    stats.map(|(shelf, record)| Ok((shelf, decode_shelf_stats(&record.key, &record.value)?))).collect()
}

/// Some records as they are, to remember them as one. This is never stored.
#[derive(Clone, PartialEq, Message)]
struct RecordList {
    #[prost(message, repeated, tag = "1")]
    records: Vec<ListedRecord>,
}

#[derive(Clone, PartialEq, Message)]
struct ListedRecord {
    #[prost(string, tag = "1")]
    key: String,
    #[prost(bytes = "bytes", tag = "2")]
    value: Bytes,
}

pub(crate) fn encode_list(records: Vec<StoredRecord>) -> Vec<u8> {
    let records = records.into_iter().map(|record| ListedRecord { key: record.key, value: record.value });
    RecordList { records: records.collect() }.encode_to_vec()
}

/// Reads the nodes from a list of their records. The stats of a node come after it.
pub(crate) fn decode_nodes(list: &[u8]) -> Result<Vec<Node>, Error> {
    let list: RecordList = read_record(key::NODES, list)?;
    let mut nodes: Vec<Node> = Vec::new();
    for ListedRecord { key, value } in list.records {
        if let Some(node) = nodes.last_mut()
            && key == key::stats(&key::node_online(node.id))
        {
            node.stats = Some(read::node_stats(&key, &value)?);
        } else if let Some(Ok(id)) = key.strip_prefix(key::NODES).map(str::parse) {
            nodes.push(Node { id: NodeId::new(id), record: read::node(&key, &value)?, stats: None });
        }
        // Stats without a node are left when it goes away between the two
    }
    Ok(nodes)
}

/// Reads what a node only writes.
pub(crate) mod read {
    use super::*;

    pub(crate) fn node(key: &str, value: &[u8]) -> Result<NodeRecord, Error> {
        let node: NodeOnline = read_record(key, value)?;
        Ok(NodeRecord {
            data_address: node.data_address,
            replica_address: node.replica_address,
            zone: node.zone,
            version: node.version,
            started_ms: node.started_ms,
            format: node.format.unwrap_or(1),
        })
    }

    pub(crate) fn node_stats(key: &str, value: &[u8]) -> Result<NodeStats, Error> {
        let stats: NodeOnlineStats = read_record(key, value)?;
        let room = |room: Option<Room>| {
            let room = room.unwrap_or_default();
            DiskStats {
                shelves: room.shelves,
                writable: room.writable,
                total_bytes: room.total_bytes,
                free_bytes: room.free_bytes,
            }
        };
        Ok(NodeStats { ssd: room(stats.ssd), hdd: room(stats.hdd) })
    }
}

#[cfg(test)]
#[path = "tests/encoding.rs"]
mod tests;
