use std::fs;
use std::num::NonZeroU64;
use std::path::Path;
use std::path::PathBuf;

use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;
use ouroblob_types::NodeId;
use serde::Deserialize;

use crate::error::Error;

/// The config file of a node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    id: NonZeroU64,
    #[serde(default)]
    zone: String,
    oxia: Oxia,
    #[serde(default = "default_dir")]
    dir: PathBuf,
    /// For tests, and to try it out without disks to mount.
    #[serde(default)]
    allow_unmounted: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Oxia {
    address: String,
    namespace: Option<String>,
}

fn default_dir() -> PathBuf {
    "/ouroblob".into()
}

impl Config {
    pub(crate) fn read(path: &Path) -> Result<Self, Error> {
        let text = fs::read_to_string(path)
            .map_err(|source| Error::ReadConfig { path: path.to_path_buf(), source })?;
        toml::from_str(&text).map_err(|source| Error::Config { path: path.to_path_buf(), source })
    }

    /// How to reach the cluster state.
    pub(crate) fn oxia(&self) -> OxiaOptions {
        let mut options = OxiaOptions::new(&self.oxia.address);
        if let Some(namespace) = &self.oxia.namespace {
            options.namespace.clone_from(namespace);
        }
        options
    }

    pub(crate) fn node(&self) -> NodeOptions {
        NodeOptions {
            id: NodeId::new(self.id.get()),
            zone: self.zone.clone(),
            dir: self.dir.clone(),
            allow_unmounted: self.allow_unmounted,
        }
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
