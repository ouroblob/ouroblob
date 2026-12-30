use std::cmp::Reverse;

use ouroblob_meta::Node;
use ouroblob_types::NodeId;

/// Room that is left alone on each node.
const RESERVE: u64 = 1 << 30;

/// Returns how much room a node has for new data.
pub(crate) fn free_bytes(node: &Node) -> u64 {
    let stats = node.stats.unwrap_or_default();
    let writable = [stats.ssd, stats.hdd].into_iter().filter(|disks| disks.writable > 0);
    writable.map(|disks| disks.free_bytes).sum()
}

/// Picks a node for `bytes` more, of what has copies on `used`, or nothing if none has
/// room. It takes `preferred` if it can, and then a node in a zone with as few copies as
/// possible, and there the one with the most room.
pub(crate) fn node_pick(
    nodes: &[Node],
    used: &[NodeId],
    preferred: Option<NodeId>,
    bytes: u64,
) -> Option<NodeId> {
    let in_zone =
        |zone: &str| nodes.iter().filter(|node| used.contains(&node.id) && node.record.zone == zone).count();
    let usable = nodes.iter().filter(|node| {
        !used.contains(&node.id) && !node.record.data_address.is_empty() && free_bytes(node) > RESERVE + bytes
    });
    let rank = |node: &&Node| {
        (Some(node.id) != preferred, in_zone(&node.record.zone), Reverse(free_bytes(node)), node.id)
    };
    usable.min_by_key(rank).map(|node| node.id)
}

#[cfg(test)]
#[path = "tests/placement.rs"]
mod tests;
