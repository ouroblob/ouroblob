//! How much room the shelves have, and whether they work.

use ouroblob_meta::ShelfStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_shelf::Shelf;

/// What a shelf keeps free: enough for one more volume, and for the file system
/// to work well.
const RESERVE: u64 = 1 << 30;
/// About as much space as a volume needs that is still being written.
const VOLUME: u64 = 256 << 20;

/// Measures a shelf.
pub(crate) async fn measure(shelf: &Shelf) -> Result<ShelfStats, ouroblob_shelf::Error> {
    let stats = shelf.stats().await?;
    let status = if shelf.failing() {
        ShelfStatus::Failing
    } else if has_room(stats.free_bytes, shelf.writing()) {
        ShelfStatus::Online
    } else {
        ShelfStatus::Full
    };
    Ok(ShelfStats {
        status,
        total_bytes: stats.total_bytes,
        free_bytes: stats.free_bytes,
        volumes: stats.volumes,
    })
}

/// Whether a shelf can take one more volume, next to those that are being
/// written and still need their space.
pub(crate) fn has_room(free_bytes: u64, writing: usize) -> bool {
    free_bytes >= (writing as u64).saturating_mul(VOLUME).saturating_add(RESERVE)
}
