use std::env;
use std::fmt;
use std::io;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::path::Path;
use std::path::PathBuf;

use ouroblob_meta::OxiaOptions;
use ouroblob_trust::Certificates;
use ouroblob_trust::MIN_SECRET;
use ouroblob_trust::Secrets;
use ouroblob_trust::Trust;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::DeserializeOwned;
use serde::de::Error as _;

use crate::error::Error;
use crate::variables;

/// Reads the text of a config file. `${NAME}` in it is a variable of the environment, and
/// `${file:/path}` the content of a file. Those that are missing are `instead`, or an error.
async fn read_text(path: &Path, instead: Option<&str>) -> Result<String, Error> {
    let text = compio::fs::read(path).await;
    let text = text.and_then(|text| String::from_utf8(text).map_err(io::Error::other));
    let text = text.map_err(|source| Error::ReadConfig { path: path.to_path_buf(), source })?;
    let find = async |name: &str| {
        let found = match name.strip_prefix("file:") {
            Some(path) => {
                let text = compio::fs::read(path).await.ok().and_then(|text| String::from_utf8(text).ok());
                // Most editors end a file with a new line
                text.map(|text| text.strip_suffix('\n').map(str::to_owned).unwrap_or(text))
            }
            None => env::var(name).ok(),
        };
        found.or_else(|| instead.map(str::to_owned))
    };
    variables::fill(&text, find).await.map_err(|name| Error::Variable { path: path.to_path_buf(), name })
}

/// Says what is wrong with a config, but nothing of what it has in it: there may be a secret.
fn wrong_config(path: &Path, text: &str, error: &toml::de::Error) -> Error {
    let line = error.span().map(|span| text.get(..span.start).unwrap_or_default().matches('\n').count() + 1);
    let place = line.map(|line| format!("line {line}: ")).unwrap_or_default();
    let message = error.message();
    // Such as ``invalid type: integer `7`, expected a string``
    let reason = match message.rsplit_once(", expected ") {
        Some((found, expected)) if found.starts_with("invalid ") => {
            let kind = found.split(['`', '"']).next().unwrap_or_default().trim_end();
            format!("{kind}, expected {expected}")
        }
        _ => message.to_owned(),
    };
    Error::Config { path: path.to_path_buf(), reason: format!("{place}{reason}") }
}

/// Reads a config file. `check` says what is wrong with a config that has the right form.
pub(crate) async fn read<T: DeserializeOwned>(
    path: &Path,
    check: impl FnOnce(&T) -> Result<(), &'static str>,
) -> Result<T, Error> {
    let text = read_text(path, None).await?;
    let config = toml::from_str(&text).and_then(|config| match check(&config) {
        Ok(()) => Ok(config),
        Err(error) => Err(toml::de::Error::custom(error)),
    });
    config.map_err(|error| wrong_config(path, &text, &error))
}

/// What a config file says about who may use the program. The rest of it may be wrong, as long
/// as it is TOML.
#[derive(PartialEq)]
pub(crate) struct Access {
    path: PathBuf,
    config: toml::Table,
}

/// Stands for what is missing.
const MISSING: &str = "\0missing\0";

impl Access {
    pub(crate) async fn read(path: &Path) -> Result<Self, Error> {
        let text = read_text(path, Some(MISSING)).await?;
        let config = toml::from_str(&text).map_err(|error| wrong_config(path, &text, &error))?;
        Ok(Self { path: path.to_path_buf(), config })
    }

    /// Reads what the config has under a name, unless something is missing in it.
    fn parse<T: DeserializeOwned>(&self, name: &str, value: toml::Value) -> Result<T, Error> {
        if format!("{value:?}").contains(&*MISSING.escape_debug().to_string()) {
            let reason = format!("a variable or a file is missing in `{name}`");
            return Err(Error::Config { path: self.path.clone(), reason });
        }
        value.try_into().map_err(|error| wrong_config(&self.path, "", &error))
    }

    /// Returns the keys of a gateway.
    pub(crate) fn keys<T: DeserializeOwned>(&self) -> Result<T, Error> {
        let keys = self.config.get("gateway").and_then(|gateway| gateway.get("keys")).cloned();
        let missing = || Error::Config { path: self.path.clone(), reason: "missing field `keys`".to_owned() };
        self.parse("keys", keys.ok_or_else(missing)?)
    }

    /// Has `trust` go by the secrets that the config has now.
    pub(crate) fn apply(&self, trust: &Trust) -> Result<(), Error> {
        let mut cluster = self.config.get("cluster").cloned().unwrap_or(toml::Table::new().into());
        // The certificates may be wrong
        cluster.as_table_mut().map(|cluster| cluster.remove("tls"));
        let cluster: Cluster = self.parse("cluster", cluster)?;
        let wrong = |reason: &str| Error::Config { path: self.path.clone(), reason: reason.to_owned() };
        cluster.check().map_err(wrong)?;
        trust.set_secrets(cluster.secrets());
        Ok(())
    }
}

/// How to reach the cluster state.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Oxia {
    #[serde(deserialize_with = "address")]
    address: String,
    namespace: Option<String>,
}

impl Oxia {
    pub(crate) fn options(&self) -> OxiaOptions {
        let mut options = OxiaOptions::new(&self.address);
        if let Some(namespace) = &self.namespace {
            options.namespace.clone_from(namespace);
        }
        options
    }
}

/// How the parts of a cluster know each other.
#[derive(Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cluster {
    secret: Option<String>,
    /// Counts as well, until all parts have the new one. Empty is none.
    #[serde(default)]
    old_secret: String,
    /// Trusts everybody. Whoever reaches a node can delete data then.
    #[serde(default)]
    insecure_internal: bool,
    /// Without it, nothing is encrypted.
    tls: Option<ClusterTls>,
}

/// What is in PEM files, not where they are.
#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ClusterTls {
    #[serde(deserialize_with = "pem")]
    ca: String,
    #[serde(deserialize_with = "pem")]
    certificate: String,
    #[serde(deserialize_with = "pem")]
    key: String,
}

/// Without the secrets.
impl fmt::Debug for Cluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.secrets(), f)
    }
}

impl Cluster {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        let secrets = self.secrets();
        if secrets.secret.is_none() && secrets.old_secret.is_some() {
            return Err("`old_secret` needs a `secret`");
        }
        if secrets.secret.iter().chain(&secrets.old_secret).any(|secret| secret.len() < MIN_SECRET) {
            return Err(
                "a secret of the cluster needs 32 characters or more, such as of `openssl rand -hex 32`",
            );
        }
        Ok(())
    }

    /// How it knows the others, and they it.
    pub(crate) fn trust(&self) -> Result<Trust, Error> {
        let trust = Trust::new(self.secrets());
        match self.certificates() {
            Some(certificates) => trust.with_tls(certificates).map_err(Error::Certificates),
            None => Ok(trust),
        }
    }

    /// Has `trust` show and trust the certificates of this from now on.
    pub(crate) fn apply(&self, trust: &Trust) -> Result<(), Error> {
        let certificates = self.certificates();
        if certificates.is_some() != trust.server_tls().is_some() {
            return Err(Error::Restart);
        }
        if let Some(certificates) = certificates {
            trust.set_certificates(certificates).map_err(Error::Certificates)?;
        }
        Ok(())
    }

    fn certificates(&self) -> Option<Certificates> {
        let ClusterTls { ca, certificate, key } = self.tls.as_ref()?;
        let [ca, certificate, key] = [ca, certificate, key].map(|pem| pem.clone().into_bytes());
        Some(Certificates { ca, certificate, key })
    }

    pub(crate) fn secrets(&self) -> Secrets {
        Secrets {
            secret: self.secret.clone(),
            old_secret: Some(self.old_secret.clone()).filter(|secret| !secret.is_empty()),
            insecure: self.insecure_internal,
        }
    }
}

/// Reads the text of a PEM file.
pub(crate) fn pem<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let text = String::deserialize(deserializer)?;
    if text.contains("-----BEGIN ") {
        Ok(text)
    } else {
        Err(D::Error::custom("expected what a PEM file has in it, such as `${file:/path}`"))
    }
}

/// Reads the address of a service. A wrong one would look like a service that is
/// away for now, and the program would wait for it.
pub(crate) fn address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let address = String::deserialize(deserializer)?;
    if is_address(&address) {
        Ok(address)
    } else {
        let expected = "expected a host and a port, such as `localhost:6648` or `[::1]:6648`";
        Err(D::Error::custom(format!("wrong address `{address}`, {expected}")))
    }
}

pub(crate) fn advertised_address<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    address(deserializer).map(Some)
}

pub(crate) fn listen_address<'de, D: Deserializer<'de>>(deserializer: D) -> Result<SocketAddr, D::Error> {
    let address = SocketAddr::deserialize(deserializer)?;
    // Nobody would know which one it gets
    if address.port() == 0 { Err(D::Error::custom("port 0 can't be used")) } else { Ok(address) }
}

pub(crate) fn optional_listen_address<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<SocketAddr>, D::Error> {
    listen_address(deserializer).map(Some)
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
