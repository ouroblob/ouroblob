use std::num::NonZeroU32;
use std::path::Path;
use std::time::Duration;

use ouroblob_compactor::CompactorOptions;
use ouroblob_meta::OxiaOptions;
use ouroblob_trust::Trust;
use ouroblob_types::MAX_WRITE_TIME;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Cluster;
use crate::config_file::Oxia;
use crate::duration::duration;
use crate::error::Error;
use crate::metrics::Metrics;

/// The config file of a compactor. Everything but `oxia` can be left out.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CompactorConfig {
    oxia: Oxia,
    #[serde(default)]
    cluster: Cluster,
    /// How often it looks for something to do.
    #[serde(default = "interval", deserialize_with = "duration")]
    interval: Duration,
    /// How old data must be at least that is moved or deleted: `24h` or more.
    #[serde(default = "min_age", deserialize_with = "duration")]
    min_age: Duration,
    /// How long data stays that nothing uses any more, for those who still read it.
    #[serde(default = "delete_delay", deserialize_with = "duration")]
    delete_delay: Duration,
    /// Volumes of which less is used than this part, from 0 to 1, are emptied.
    #[serde(default = "max_used")]
    max_used: f64,
    /// How many MiB it reads from each node in a second, and writes to it.
    #[serde(default = "max_rate")]
    max_rate: NonZeroU32,
    /// The same while it repairs what was lost.
    #[serde(default = "repair_rate")]
    repair_rate: NonZeroU32,
    /// How many MiB of memory it takes for the data that it moves.
    #[serde(default = "max_memory")]
    max_memory: NonZeroU32,
    /// How long a disk must be away until its data is copied from others.
    #[serde(default = "repair_after", deserialize_with = "duration")]
    repair_after: Duration,
    /// How often it reads all old data to find what is damaged.
    #[serde(default = "check_interval", deserialize_with = "duration")]
    check_interval: Duration,
    /// Where to ask how it is, if anyone may.
    metrics: Option<Metrics>,
}

fn interval() -> Duration {
    CompactorOptions::default().interval
}

fn min_age() -> Duration {
    CompactorOptions::default().min_age
}

fn delete_delay() -> Duration {
    CompactorOptions::default().delete_delay
}

fn max_used() -> f64 {
    CompactorOptions::default().max_used
}

fn max_rate() -> NonZeroU32 {
    NonZeroU32::new(100).expect("not zero")
}

fn repair_rate() -> NonZeroU32 {
    NonZeroU32::new(400).expect("not zero")
}

fn max_memory() -> NonZeroU32 {
    NonZeroU32::new(1024).expect("not zero")
}

fn repair_after() -> Duration {
    CompactorOptions::default().repair_after
}

fn check_interval() -> Duration {
    CompactorOptions::default().check_interval
}

impl CompactorConfig {
    pub(crate) async fn read(path: &Path) -> Result<Self, Error> {
        config_file::read(path, |config: &Self| {
            config.cluster.check()?;
            if !(0.0..=1.0).contains(&config.max_used) {
                return Err("`max_used` is from 0 to 1");
            }
            if config.min_age < 2 * MAX_WRITE_TIME {
                return Err("`min_age` must be at least `24h`, as writing an object may take 12 hours");
            }
            Ok(())
        })
        .await
    }

    pub(crate) fn metrics(&self) -> Option<Metrics> {
        self.metrics
    }

    /// How it knows the other parts of the cluster.
    pub(crate) fn trust(&self) -> Result<Trust, Error> {
        self.cluster.trust()
    }

    /// Has `trust` show and trust the certificates of this config from now on.
    pub(crate) fn apply(&self, trust: &Trust) -> Result<(), Error> {
        self.cluster.apply(trust)
    }

    /// How to reach the cluster state.
    pub(crate) fn oxia(&self) -> OxiaOptions {
        self.oxia.options()
    }

    pub(crate) fn compactor(&self) -> CompactorOptions {
        CompactorOptions {
            interval: self.interval,
            min_age: self.min_age,
            delete_delay: self.delete_delay,
            max_used: self.max_used,
            max_rate: u64::from(self.max_rate.get()) << 20,
            repair_rate: u64::from(self.repair_rate.get()) << 20,
            max_memory: u64::from(self.max_memory.get()) << 20,
            repair_after: self.repair_after,
            check_interval: self.check_interval,
            ..CompactorOptions::default()
        }
    }
}

#[cfg(test)]
#[path = "tests/compactor_config.rs"]
mod tests;
