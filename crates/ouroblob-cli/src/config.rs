use std::env;
use std::fs;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::num::NonZeroU16;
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
use serde::Deserializer;
use serde::de::Error as _;

use crate::error::Error;
use crate::variables;

/// The config file of a node. `${NAME}` in it is a variable of the environment.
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
    #[serde(deserialize_with = "listen_address")]
    listen: SocketAddr,
    /// What they connect to, if that is another address.
    #[serde(default, deserialize_with = "advertised_address")]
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

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Oxia {
    #[serde(deserialize_with = "address")]
    address: String,
    namespace: Option<String>,
}

fn default_dir() -> PathBuf {
    "/ouroblob".into()
}

/// Reads the address of a service. A wrong one would look like a service that is
/// away for now, and the node would wait for it.
fn address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let address = String::deserialize(deserializer)?;
    if is_address(&address) {
        Ok(address)
    } else {
        let expected = "expected a host and a port, such as `localhost:6648` or `[::1]:6648`";
        Err(D::Error::custom(format!("wrong address `{address}`, {expected}")))
    }
}

fn advertised_address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    address(deserializer).map(Some)
}

fn listen_address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<SocketAddr, D::Error> {
    let address = SocketAddr::deserialize(deserializer)?;
    // Nobody would know which one it gets
    if address.port() == 0 { Err(D::Error::custom("port 0 can't be used")) } else { Ok(address) }
}

/// Whether it is a host, or an IPv6 address in brackets, with a port.
fn is_address(address: &str) -> bool {
    let Some((host, port)) = address.rsplit_once(':') else { return false };
    let host_fits = match host.strip_prefix('[').and_then(|host| host.strip_suffix(']')) {
        Some(ip) => ip.parse::<Ipv6Addr>().is_ok(),
        None => !host.is_empty() && host.chars().all(|c| c.is_ascii_alphanumeric() || "-._".contains(c)),
    };
    // It would also read a port with a plus
    host_fits && !port.starts_with('+') && port.parse::<NonZeroU16>().is_ok()
}

impl Config {
    pub(crate) fn read(path: &Path) -> Result<Self, Error> {
        let text = fs::read_to_string(path)
            .map_err(|source| Error::ReadConfig { path: path.to_path_buf(), source })?;
        let text = variables::fill(&text, |name| env::var(name).ok())
            .map_err(|name| Error::Variable { path: path.to_path_buf(), name })?;
        toml::from_str::<Self>(&text)
            .and_then(|config| match config.node_id() {
                Ok(_) => Ok(config),
                Err(error) => Err(toml::de::Error::custom(error)),
            })
            .map_err(|source| Error::Config { path: path.to_path_buf(), source })
    }

    /// How to reach the cluster state.
    pub(crate) fn oxia(&self) -> OxiaOptions {
        let mut options = OxiaOptions::new(&self.oxia.address);
        if let Some(namespace) = &self.oxia.namespace {
            options.namespace.clone_from(namespace);
        }
        options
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
            dir: self.dir.clone(),
            allow_unmounted: self.allow_unmounted,
        }
    }

    /// How to serve users, if it does.
    pub(crate) fn server(&self) -> Option<ServerOptions> {
        let Listener { listen, slots, .. } = self.server.as_ref()?;
        let cores = || thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        Some(ServerOptions { listen: *listen, slots: slots.unwrap_or_else(cores) })
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
