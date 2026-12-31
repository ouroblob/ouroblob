//! How much room the shelves have, whether they work, and when that is worth
//! telling.

use ouroblob_meta::DiskStats;
use ouroblob_meta::NodeStats;
use ouroblob_meta::ShelfStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk;

/// What a shelf keeps free in any case: enough for one more volume, and for the file system
/// to work well.
const LEAST: u64 = 1 << 30;
/// The most that is kept free for whoever frees space, unless somebody has said how much.
const RESERVE: u64 = 20 << 30;

/// How much of a disk users leave free. To free space, what is still used of old volumes is
/// written somewhere else first, and that needs room.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reserve {
    /// A twentieth of it, but not more than 20 GiB.
    #[default]
    Default,
    /// So many hundredths of it.
    Percent(u8),
    /// So many bytes.
    Bytes(u64),
}

impl Reserve {
    /// Returns how much that is of a disk.
    pub(crate) fn of(self, total_bytes: u64) -> u64 {
        let reserve = match self {
            Self::Default => (total_bytes / 20).min(RESERVE),
            Self::Percent(percent) => total_bytes / 100 * u64::from(percent),
            Self::Bytes(bytes) => bytes,
        };
        reserve.max(LEAST)
    }
}
/// About as much space as a volume needs that is still being written.
pub(crate) const VOLUME: u64 = 256 << 20;

/// Measures a shelf. It is full once only the reserve is left.
pub(crate) async fn measure(shelf: &Shelf, reserve: Reserve) -> Result<ShelfStats, ouroblob_shelf::Error> {
    let stats = shelf.stats().await?;
    let load = shelf.load();
    let status = if load.failing {
        ShelfStatus::Failing
    } else if load.full || !has_room(stats.free_bytes, load.writing, reserve.of(stats.total_bytes)) {
        ShelfStatus::Full
    } else {
        ShelfStatus::Online
    };
    Ok(ShelfStats {
        status,
        total_bytes: stats.total_bytes,
        free_bytes: stats.free_bytes,
        volumes: stats.volumes,
    })
}

/// Whether a shelf can take one more volume, next to those that are being
/// written and still need their space, and leave so much free, or as much as it takes to work.
pub(crate) fn has_room(free_bytes: u64, writing: usize, reserve: u64) -> bool {
    free_bytes >= (writing as u64).saturating_mul(VOLUME).saturating_add(reserve.max(LEAST))
}

/// Adds up the shelves of a node. Those that take no new data have no stats here. What is left
/// on those that are full is counted, too, as it is there for whoever frees space, but users can
/// only write to a node with one that isn't.
pub(crate) fn add_up(shelves: impl Iterator<Item = (Disk, Option<ShelfStats>)>) -> NodeStats {
    let mut node = NodeStats::default();
    for (disk, stats) in shelves {
        let sum = match disk {
            Disk::Ssd => &mut node.ssd,
            Disk::Hdd => &mut node.hdd,
        };
        sum.shelves += 1;
        if let Some(stats) = stats.filter(|stats| stats.status != ShelfStatus::Failing) {
            sum.writable += u32::from(stats.status == ShelfStatus::Online);
            sum.total_bytes += stats.total_bytes;
            sum.free_bytes += stats.free_bytes;
        }
    }
    node
}

/// Whether a shelf has changed so much that the cluster should know.
pub(crate) fn shelf_changed(old: &ShelfStats, new: &ShelfStats) -> bool {
    let space = |stats: &ShelfStats| (stats.total_bytes, stats.free_bytes);
    old.status != new.status || space_changed(space(old), space(new))
}

/// Whether a node has changed so much that the cluster should know.
pub(crate) fn node_changed(old: &NodeStats, new: &NodeStats) -> bool {
    let count = |stats: &DiskStats| (stats.shelves, stats.writable);
    let space = |stats: &DiskStats| (stats.total_bytes, stats.free_bytes);
    [(&old.ssd, &new.ssd), (&old.hdd, &new.hdd)]
        .into_iter()
        .any(|(old, new)| count(old) != count(new) || space_changed(space(old), space(new)))
}

/// Compares the total and the free space. Less than 1% isn't worth a write.
fn space_changed((old_total, old_free): (u64, u64), (total, free): (u64, u64)) -> bool {
    old_total != total || (old_free != free && old_free.abs_diff(free) >= total / 100)
}

#[cfg(test)]
#[path = "tests/stats.rs"]
mod tests;
