use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use ouroblob::objects::BufferBudget;
use ouroblob_archive::BucketOptions;
use ouroblob_meta::OxiaOptions;
use ouroblob_s3::AccessKey;
use ouroblob_s3::Server;
use ouroblob_s3::ServerCertificate;
use ouroblob_s3::ServerOptions;
use ouroblob_trust::Trust;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Access;
use crate::config_file::Archive;
use crate::config_file::Cluster;
use crate::config_file::Oxia;
use crate::error::Error;
use crate::metrics::Metrics;

/// The config file of a gateway.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct GatewayConfig {
    /// It reads from nodes in the same zone if it can.
    #[serde(default)]
    zone: String,
    oxia: Oxia,
    #[serde(default)]
    cluster: Cluster,
    /// `gateway` was its name before 0.3.0.
    #[serde(alias = "gateway")]
    s3: Gateway,
    /// Where old data is, if a compactor moves it there.
    archive: Option<Archive>,
    /// Where to ask how it is, if anyone may.
    metrics: Option<Metrics>,
}

/// How long a read from the archive may take in all. A client would not wait much longer.
const ARCHIVE_TIMEOUT: Duration = Duration::from_secs(12);

/// How users reach the gateway.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Gateway {
    #[serde(deserialize_with = "config_file::listen_address")]
    listen: SocketAddr,
    domain: Option<String>,
    region: Option<String>,
    threads: Option<NonZeroUsize>,
    max_connections: Option<NonZeroUsize>,
    /// How many MiB all threads together keep in memory of what is read and written.
    buffer_mib: Option<NonZeroU32>,
    /// Without it, connections are not encrypted.
    tls: Option<GatewayTls>,
    keys: Vec<Key>,
}

/// What is in PEM files, not where they are.
#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct GatewayTls {
    #[serde(deserialize_with = "config_file::pem")]
    certificate: String,
    #[serde(deserialize_with = "config_file::pem")]
    key: String,
}

/// Without the key.
impl std::fmt::Debug for GatewayTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayTls").finish_non_exhaustive()
    }
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Key {
    access_key: String,
    secret_key: String,
    /// The access key that the secret belongs to, if that comes from another place: a config and
    /// the files that it names may not change at the same time.
    secret_is_for: Option<String>,
    #[serde(default)]
    read_only: bool,
    /// The only ones that it can use. Names can have a `*`.
    buckets: Option<Vec<String>>,
}

/// Without the secret.
impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Key").field("access_key", &self.access_key).finish_non_exhaustive()
    }
}

impl GatewayConfig {
    pub(crate) async fn read(path: &Path) -> Result<Self, Error> {
        config_file::read(path, |config: &Self| {
            config.cluster.check()?;
            config.archive.as_ref().map_or(Ok(()), Archive::check)?;
            config.oxia.check()?;
            config.s3.check()
        })
        .await
    }

    /// How it knows the other parts of the cluster.
    pub(crate) fn trust(&self) -> Result<Trust, Error> {
        self.cluster.trust()
    }

    pub(crate) fn metrics(&self) -> Option<Metrics> {
        self.metrics
    }

    /// How to reach the archive, and how its names start.
    pub(crate) fn archive(&self) -> Option<(BucketOptions, String)> {
        Some(self.archive.as_ref()?.options(ARCHIVE_TIMEOUT))
    }

    /// Has `trust` and `server` show the certificates of this config from now on, Oxia see its
    /// token, and requests to the archive use its key.
    pub(crate) fn apply(
        &self,
        trust: &Trust,
        server: &Server,
        oxia: &OxiaOptions,
        archive: Option<&(BucketOptions, String)>,
    ) -> Result<(), Error> {
        let ServerOptions { certificate, .. } = self.server();
        // One that is wrong doesn't keep the others from being used
        let of_archive = Archive::apply(self.archive.as_ref(), archive);
        let others = self.oxia.apply(oxia).and(self.cluster.apply(trust));
        match &certificate {
            Some(certificate) if server.is_encrypted() => server.set_certificate(certificate)?,
            None if !server.is_encrypted() => {}
            _ => return Err(Error::Restart),
        }
        others.and(of_archive)
    }

    /// Has `trust` and `server` go by the secrets and keys that a config has now.
    pub(crate) fn trust_only(access: &Access, trust: &Trust, server: &Server) -> Result<(), Error> {
        // One that is wrong doesn't keep the other from being used
        let of_cluster = access.apply(trust);
        let wrong = |reason: &str| Error::Keys(reason.to_owned());
        let keys: Vec<Key> = access.keys()?;
        check_keys(&keys).map_err(wrong)?;
        server.set_keys(access_keys(&keys));
        of_cluster
    }

    /// How to reach the cluster state.
    pub(crate) fn oxia(&self) -> OxiaOptions {
        self.oxia.options()
    }

    pub(crate) fn zone(&self) -> &str {
        &self.zone
    }

    /// What all threads share for what they read and write.
    pub(crate) fn buffers(&self) -> BufferBudget {
        let mib = self.s3.buffer_mib.map(|mib| u64::from(mib.get()));
        mib.map_or_else(BufferBudget::default, |mib| BufferBudget::new(mib << 20))
    }

    pub(crate) fn server(&self) -> ServerOptions {
        let Gateway { listen, domain, region, threads, max_connections, tls, keys, .. } = &self.s3;
        let keys = access_keys(keys);
        let mut options = ServerOptions::new(*listen, keys);
        options.domain.clone_from(domain);
        options.region.clone_from(region);
        options.threads = *threads;
        options.certificate = tls.as_ref().map(|GatewayTls { certificate, key }| ServerCertificate {
            certificate: certificate.clone().into_bytes(),
            key: key.clone().into_bytes(),
        });
        if let Some(max) = max_connections {
            options.max_connections = max.get();
        }
        options
    }
}

impl Gateway {
    fn check(&self) -> Result<(), &'static str> {
        let is_empty = |text: &Option<String>| text.as_deref() == Some("");
        if is_empty(&self.domain) || is_empty(&self.region) {
            return Err("`domain` and `region` can be left out, but not be empty");
        }
        if self.keys.is_empty() {
            return Err("nobody can use it without `keys`");
        }
        check_keys(&self.keys)
    }
}

fn access_keys(keys: &[Key]) -> Vec<AccessKey> {
    let access_key = |key: &Key| AccessKey {
        read_only: key.read_only,
        buckets: key.buckets.clone(),
        ..AccessKey::new(&key.access_key, &key.secret_key)
    };
    keys.iter().map(access_key).collect()
}

fn check_keys(keys: &[Key]) -> Result<(), &'static str> {
    if keys.iter().any(|key| key.access_key.is_empty() || key.secret_key.is_empty()) {
        return Err("a key can't be empty");
    }
    let is_mixed = |key: &Key| key.secret_is_for.as_ref().is_some_and(|of| *of != key.access_key);
    if keys.iter().any(is_mixed) {
        return Err("the `secret_key` of a key belongs to another `access_key`, as `secret_is_for` says");
    }
    let is_wrong = |name: &String| {
        let known = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "-.*".contains(c);
        name.is_empty() || !name.chars().all(known) || name.matches('*').count() > 1
    };
    if keys.iter().flat_map(|key| &key.buckets).flatten().any(is_wrong) {
        return Err("`buckets` has names of buckets, with one `*` or none");
    }
    let names: BTreeSet<_> = keys.iter().map(|key| &key.access_key).collect();
    if names.len() < keys.len() { Err("two keys have the same `access_key`") } else { Ok(()) }
}

#[cfg(test)]
#[path = "tests/gateway_config.rs"]
mod tests;
