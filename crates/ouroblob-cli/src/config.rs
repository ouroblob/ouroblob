use std::env;
use std::fs;
use std::net::Ipv6Addr;
use std::num::NonZeroU16;
use std::num::NonZeroU64;
use std::path::Path;
use std::path::PathBuf;

use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;
use ouroblob_types::NodeId;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::Error as _;

use crate::error::Error;
use crate::variables;

/// The config file of a node. `${NAME}` in it is a variable of the environment.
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
            data_address: String::new(),
            dir: self.dir.clone(),
            allow_unmounted: self.allow_unmounted,
        }
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
