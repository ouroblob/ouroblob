//! The keys of the records. Ids in them have 20 digits, so that they sort
//! like the numbers.

use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

/// Holds the last shelf id that was given out.
pub(crate) const SHELF_SEQUENCE: &str = "shelf:sequence";

/// The keys of the guards start with it, and no others. Some of them are missing once the store has
/// lost records. The value of one is empty until all are there.
pub const GUARDS: &str = "guard:";
pub(crate) const GUARDS_END: &str = "guard;";
/// How many of these there are. They are spread by chance: with 64 shards of the same size, the chance
/// that one has none is less than 1 in 100,000.
pub const GUARD_COUNT: usize = 1024;
/// The same for the guards since 0.3.0, which are spread evenly: see [`guard_keys`](crate::guard_keys).
pub const EVEN_GUARDS: &str = "mark:";
pub(crate) const EVEN_GUARDS_END: &str = "mark;";

/// Holds a registered shelf.
pub(crate) fn shelf(uuid: Uuid) -> String {
    format!("shelf:{uuid}")
}

/// The keys of the registered shelves are between these two, and no others.
pub(crate) const SHELVES: &str = "shelf:0";
pub(crate) const SHELVES_END: &str = "shelf:g";

/// Returns the UUID that a key of [`shelf`] has.
pub(crate) fn registered_shelf(key: &str) -> Option<Uuid> {
    key.strip_prefix("shelf:")?.parse().ok()
}

/// The keys of the shelves that nodes have and their stats start with it, and no
/// others.
pub(crate) const SHELVES_ONLINE: &str = "shelf:online:";
/// Comes after all keys that start with [`SHELVES_ONLINE`].
pub(crate) const SHELVES_ONLINE_END: &str = "shelf:online;";

/// Holds the node that has the shelf, as long as the node lives.
pub(crate) fn shelf_online(shelf: ShelfId) -> String {
    format!("{SHELVES_ONLINE}{}", digits(shelf.get()))
}

/// Returns the shelf that a key of [`shelf_online`] is about. None for other keys, such as
/// that of its stats.
pub(crate) fn online_shelf(key: &str) -> Option<ShelfId> {
    key.strip_prefix(SHELVES_ONLINE)?.parse().ok().map(ShelfId::new)
}

/// Is there as long as the process lives that is the compactor. Since format 3 it has another key, and
/// a record that stays is at the old one, so that no compactor of 0.2.0 ever gets it.
pub(crate) const COMPACTOR: &str = "compactor:working";
#[cfg(not(compio_sim))]
pub(crate) const OLD_COMPACTOR: &str = "compactor:online";

/// Holds what the last compactor has found out. It stays when that one ends.
pub(crate) const COMPACTOR_STATS: &str = "compactor:stats";
/// Is empty. It is written to hear what the clock of the store says.
#[cfg(not(compio_sim))]
pub(crate) const CLOCK: &str = "clock";

/// The keys of the live nodes and their stats start with it, and no others.
pub(crate) const NODES: &str = "node:online:";
/// Comes after all keys that start with [`NODES`].
pub(crate) const NODES_END: &str = "node:online;";

/// Holds the record of a node, as long as the node lives.
pub(crate) fn node_online(node: NodeId) -> String {
    format!("{NODES}{}", digits(node.get()))
}

/// Holds how a node or shelf is doing, next to its claim. In a store with
/// shards, it is on the shard of the claim.
pub(crate) fn stats(claim: &str) -> String {
    format!("{claim}:stats")
}

/// Holds a value of the config, as text.
pub(crate) fn config(name: &str) -> String {
    format!("config:{name}")
}

/// Writes an id with 20 digits, as many as the largest one has.
pub(crate) fn digits(id: u64) -> String {
    format!("{id:020}")
}

#[cfg(test)]
#[path = "tests/key.rs"]
mod tests;
