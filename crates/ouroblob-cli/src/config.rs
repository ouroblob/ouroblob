use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::thread;

use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;
use ouroblob_server::ServerOptions;
use ouroblob_types::NodeId;
use rustix::system::uname;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// The config file of a node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    id: Option<NonZeroU64>,
    /// Instead of the id: how many nodes there are before this one, such as the number
    /// of its pod.
    index: Option<u64>,
    #[serde(default)]
    zone: String,
    oxia: Oxia,
    #[serde(default = "default_dir")]
    dir: PathBuf,
    /// For tests, and to try it out without disks to mount.
    #[serde(default)]
    allow_unmounted: bool,
    /// Without it, the node only takes care of its disks.
    server: Option<Listener>,
}

/// How users reach the node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Listener {
    #[serde(deserialize_with = "config_file::listen_address")]
    listen: SocketAddr,
    /// What they connect to, if that is another address.
    #[serde(default, deserialize_with = "config_file::advertised_address")]
    advertise: Option<String>,
    /// The number of threads that serve them: one for each core if it is left out.
    slots: Option<NonZeroUsize>,
}

impl Listener {
    /// Where users reach the node. An address that stands for all of the machine says
    /// nothing to others, so its name is told then.
    fn address(&self) -> String {
        match &self.advertise {
            Some(address) => address.clone(),
            None if self.listen.ip().is_unspecified() => {
                format!("{}:{}", uname().nodename().to_string_lossy(), self.listen.port())
            }
            None => self.listen.to_string(),
        }
    }
}

fn default_dir() -> PathBuf {
    "/ouroblob".into()
}

impl Config {
    pub(crate) fn read(path: &Path) -> Result<Self, Error> {
        config_file::read(path, |config: &Self| config.node_id().map(drop))
    }

    /// How to reach the cluster state.
    pub(crate) fn oxia(&self) -> OxiaOptions {
        self.oxia.options()
    }

    /// The id, or why there is none.
    fn node_id(&self) -> Result<NodeId, &'static str> {
        let id = match (self.id, self.index) {
            (Some(id), None) => id,
            (None, Some(index)) => NonZeroU64::MIN.checked_add(index).ok_or("`index` is too large")?,
            (None, None) => return Err("missing field `id`"),
            (Some(_), Some(_)) => return Err("only one of `id` and `index` can be there"),
        };
        Ok(NodeId::new(id.get()))
    }

    pub(crate) fn node(&self) -> NodeOptions {
        NodeOptions {
            id: self.node_id().expect("it was checked when it was read"),
            zone: self.zone.clone(),
            data_address: self.server.as_ref().map(Listener::address).unwrap_or_default(),
            replica_address: String::new(),
            dir: self.dir.clone(),
            allow_unmounted: self.allow_unmounted,
        }
    }

    /// How to serve users, if it does.
    pub(crate) fn server(&self) -> Option<ServerOptions> {
        let Listener { listen, slots, .. } = self.server.as_ref()?;
        let cores = || thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        Some(ServerOptions { listen: *listen, slots: slots.unwrap_or_else(cores), internal_listen: None })
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
