use ouroblob_meta::Node;
use ouroblob_types::NodeId;

use crate::health::Health;

/// Picks a node for one more copy of a chunk that has copies on `used`.
///
/// It takes one with the best health, and then one in a zone with as
/// few copies as possible. Of those, one with more free space is more likely.
pub(crate) fn node_pick<'a>(
    nodes: &'a [Node],
    used: &[NodeId],
    health: impl Fn(NodeId) -> Health,
    rng: &mut fastrand::Rng,
) -> Option<&'a Node> {
    let rank = |node: &Node| {
        let copies = nodes.iter().filter(|other| used.contains(&other.id));
        let in_zone = copies.filter(|other| other.record.zone == node.record.zone).count();
        (health(node.id), in_zone)
    };
    let usable = nodes.iter().filter(|node| {
        !used.contains(&node.id) && !node.record.data_address.is_empty() && free_mib(node) > 0
    });
    let ranked: Vec<_> = usable.map(|node| (rank(node), node)).collect();
    let best = ranked.iter().map(|(rank, _)| *rank).min()?;
    let mut rest = ranked.iter().filter(|(rank, _)| *rank == best);
    let total = rest.clone().map(|(_, node)| free_mib(node)).sum();
    let mut at = rng.u64(0..total);
    let picked = rest.find(|(_, node)| {
        let free = free_mib(node);
        let is_here = at < free;
        at = at.saturating_sub(free);
        is_here
    });
    picked.map(|(_, node)| *node)
}

/// How much room a node has for new data, in MiB.
fn free_mib(node: &Node) -> u64 {
    node.stats.map_or(0, |stats| {
        [stats.ssd, stats.hdd]
            .iter()
            .filter(|disks| disks.writable > 0)
            .map(|disks| disks.free_bytes >> 20)
            .sum()
    })
}

#[cfg(test)]
#[path = "tests/picker.rs"]
mod tests;
