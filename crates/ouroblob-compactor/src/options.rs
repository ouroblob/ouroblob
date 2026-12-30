use std::time::Duration;

/// How the compactor works.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CompactorOptions {
    /// How often it looks for something to do.
    pub interval: Duration,
    /// How long ago a volume must have been closed. **It must be longer than anybody
    /// takes to commit an object after its first chunk was written**, or data is lost.
    pub min_age: Duration,
    /// How long nothing in a volume must be used before it is deleted, for those who
    /// still read what they have just looked up.
    pub delete_delay: Duration,
    /// Volumes of which less is used than this part, from 0 to 1, are emptied.
    pub max_used: f64,
    /// About how many bytes it reads in a second.
    pub max_rate: u64,
    /// How long it goes by what it knows about a volume, before it looks again.
    pub look_again: Duration,
}

impl Default for CompactorOptions {
    fn default() -> Self {
        const HOUR: Duration = Duration::from_secs(60 * 60);
        Self {
            interval: Duration::from_secs(10 * 60),
            min_age: 24 * HOUR,
            delete_delay: HOUR,
            max_used: 0.5,
            max_rate: 100 << 20,
            look_again: 6 * HOUR,
        }
    }
}
