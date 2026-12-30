use std::fs;
use std::num::NonZeroU64;
use std::path::Path;
use std::path::PathBuf;

use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;
use ouroblob_node::ShelfOptions;
use ouroblob_types::Disk;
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
    shelves: Vec<Shelf>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Oxia {
    address: String,
    namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Shelf {
    dir: PathBuf,
    #[serde(with = "DiskName")]
    disk: Disk,
}

/// How the kinds of disks are written.
#[derive(Deserialize)]
#[serde(remote = "Disk", rename_all = "lowercase")]
enum DiskName {
    Ssd,
    Hdd,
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
        let shelf = |shelf: &Shelf| ShelfOptions { dir: shelf.dir.clone(), disk: shelf.disk };
        NodeOptions {
            id: NodeId::new(self.id.get()),
            zone: self.zone.clone(),
            shelves: self.shelves.iter().map(shelf).collect(),
        }
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
