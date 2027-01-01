use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::num::NonZeroUsize;
use std::path::Path;
use std::path::PathBuf;
use std::thread;

use ouroblob::objects::memory;
use ouroblob_meta::OxiaOptions;
use ouroblob_node::NodeOptions;
use ouroblob_node::Reserve;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;
use rustix::system::uname;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::Error as _;

use crate::config_file;
use crate::config_file::Cluster;
use crate::config_file::Oxia;
use crate::error::Error;
use crate::metrics::Metrics;

/// The most memory for chunks that wait for the disks. A slow one needs 8 seconds for it.
const MAX_WAITING: u64 = 1 << 30;

/// The config file of a node.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    id: Option<NonZeroU64>,
    /// Instead of the id: how many nodes there are before this one, such as the number
    /// of its pod.
    index: Option<u64>,
    #[serde(default)]
    zone: String,
    oxia: Oxia,
    #[serde(default)]
    cluster: Cluster,
    #[serde(default = "default_dir")]
    dir: PathBuf,
    /// For tests, and to try it out without disks to mount.
    #[serde(default)]
    allow_unmounted: bool,
    /// How much of each disk users leave free, such as `5%` or `50GiB`.
    #[serde(default, deserialize_with = "reserve")]
    reserve: Reserve,
    /// Without it, the node only takes care of its disks.
    server: Option<Listener>,
    /// Where to ask how it is, if anyone may.
    metrics: Option<Metrics>,
}

/// How users reach the node.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Listener {
    #[serde(deserialize_with = "config_file::listen_address")]
    listen: SocketAddr,
    /// What they connect to, if that is another address.
    #[serde(default, deserialize_with = "config_file::advertised_address")]
    advertise: Option<String>,
    /// The number of threads that serve them: one for each core if it is left out.
    slots: Option<NonZeroUsize>,
    /// Where it listens for other nodes, which move volumes. Without it, they can't.
    #[serde(default, deserialize_with = "config_file::optional_listen_address")]
    internal_listen: Option<SocketAddr>,
    /// What other nodes connect to, if that is another address.
    #[serde(default, deserialize_with = "config_file::advertised_address")]
    internal_advertise: Option<String>,
    /// Whether each chunk is on disk before it is confirmed.
    #[serde(default)]
    sync: bool,
}

impl Listener {
    /// Where users reach the node.
    fn address(&self) -> String {
        address_of(self.listen, self.advertise.as_ref())
    }

    /// Where other nodes reach it, or nothing.
    fn internal_address(&self) -> String {
        let address = |listen| address_of(listen, self.internal_advertise.as_ref());
        self.internal_listen.map(address).unwrap_or_default()
    }
}

/// Where others reach who listens there. An address that stands for all of the machine
/// says nothing to them, so its name is told then.
fn address_of(listen: SocketAddr, advertise: Option<&String>) -> String {
    match advertise {
        Some(address) => address.clone(),
        None if listen.ip().is_unspecified() => {
            format!("{}:{}", uname().nodename().to_string_lossy(), listen.port())
        }
        None => listen.to_string(),
    }
}

/// Reads how much of a disk to leave free.
fn reserve<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Reserve, D::Error> {
    let text = String::deserialize(deserializer)?;
    // It would also read one with a plus
    let number =
        |text: &str| text.bytes().all(|byte| byte.is_ascii_digit()).then(|| text.parse::<u64>().ok());
    let reserve = match (text.strip_suffix('%'), text.strip_suffix("GiB")) {
        (Some(percent), _) => {
            let percent = number(percent).flatten().filter(|percent| *percent <= 50);
            percent.and_then(|percent| u8::try_from(percent).ok()).map(Reserve::Percent)
        }
        (_, Some(gib)) => number(gib).flatten().and_then(|gib| gib.checked_mul(1 << 30)).map(Reserve::Bytes),
        _ => None,
    };
    let wrong = || format!("wrong size `{text}`, expected up to `50%`, or one such as `50GiB`");
    reserve.ok_or_else(|| D::Error::custom(wrong()))
}

fn default_dir() -> PathBuf {
    "/ouroblob".into()
}

impl Config {
    pub(crate) async fn read(path: &Path) -> Result<Self, Error> {
        config_file::read(path, |config: &Self| config.check()).await
    }

    /// Checks what fits together only as a whole.
    fn check(&self) -> Result<(), &'static str> {
        self.node_id()?;
        self.cluster.check()?;
        self.oxia.check()?;
        match &self.server {
            Some(Listener { internal_listen: Some(_), .. }) if !self.cluster.secrets().can_guard() => Err(
                "whoever reaches `internal_listen` can delete data: it needs the `secret` of the `cluster`",
            ),
            Some(Listener { internal_listen: None, internal_advertise: Some(_), .. }) => {
                Err("`internal_advertise` needs `internal_listen`")
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn metrics(&self) -> Option<Metrics> {
        self.metrics
    }

    /// How it knows the other parts of the cluster.
    pub(crate) fn trust(&self) -> Result<Trust, Error> {
        self.cluster.trust()
    }

    /// Has `trust` show and trust the certificates of this config from now on, and Oxia see its
    /// token.
    pub(crate) fn apply(&self, trust: &Trust, oxia: &OxiaOptions) -> Result<(), Error> {
        // One that is wrong doesn't keep the other from being used
        self.oxia.apply(oxia).and(self.cluster.apply(trust))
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
            replica_address: self.server.as_ref().map(Listener::internal_address).unwrap_or_default(),
            dir: self.dir.clone(),
            allow_unmounted: self.allow_unmounted,
            reserve: self.reserve,
        }
    }

    /// How to serve users, if it does.
    pub(crate) fn server(&self) -> Option<ServerOptions> {
        let Listener { listen, slots, internal_listen, sync, .. } = self.server.as_ref()?;
        let cores = || thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        Some(ServerOptions {
            listen: *listen,
            slots: slots.unwrap_or_else(cores),
            internal_listen: *internal_listen,
            sync: *sync,
            max_waiting: (memory() / 4).min(MAX_WAITING),
        })
    }
}

#[cfg(test)]
#[path = "tests/config.rs"]
mod tests;
