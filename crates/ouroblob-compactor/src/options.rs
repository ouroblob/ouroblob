use std::time::Duration;

use ouroblob_types::MAX_WRITE_TIME;

/// How the compactor works.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CompactorOptions {
    /// How often it looks for something to do.
    pub interval: Duration,
    /// How long ago a volume must have been closed. It must be at least twice
    /// `max_write_time`, which leaves as much for clocks that aren't right.
    pub min_age: Duration,
    /// How long anybody takes at most from writing a chunk until the catalog lists it.
    /// **It must be as long as that of all writers**, or data is lost. Only tests may
    /// change it.
    pub max_write_time: Duration,
    /// How long nothing in a volume must be used before it is deleted, for those who
    /// still read what they have just looked up.
    pub delete_delay: Duration,
    /// Volumes of which less is used than this part, from 0 to 1, are emptied.
    pub max_used: f64,
    /// About how large the volumes of a group are.
    pub group_volume: u64,
    /// About how many bytes it reads in a second.
    pub max_rate: u64,
    /// How long it goes by what it knows about a volume, before it looks again.
    pub look_again: Duration,
    /// How often it looks at the copies of all chunks.
    pub repair_interval: Duration,
    /// How long a shelf must be away until what it has is copied from others.
    pub repair_after: Duration,
    /// How old a record must be before its chunks get more copies. A writer adds the last ones
    /// itself, after it was told that the others are there.
    pub settle_time: Duration,
    /// How often it reads all old data to find what is damaged.
    pub check_interval: Duration,
}

impl Default for CompactorOptions {
    fn default() -> Self {
        const HOUR: Duration = Duration::from_secs(60 * 60);
        Self {
            interval: Duration::from_secs(10 * 60),
            min_age: 24 * HOUR,
            max_write_time: MAX_WRITE_TIME,
            delete_delay: HOUR,
            max_used: 0.5,
            group_volume: 256 << 20,
            max_rate: 100 << 20,
            look_again: 6 * HOUR,
            repair_interval: HOUR,
            repair_after: HOUR,
            settle_time: HOUR / 12,
            check_interval: 30 * 24 * HOUR,
        }
    }
}
