use std::env;
use std::fmt;
use std::io;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use ouroblob_archive::BucketOptions;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;
use ouroblob_trust::Certificates;
use ouroblob_trust::MIN_SECRET;
use ouroblob_trust::Secrets;
use ouroblob_trust::TlsStep;
use ouroblob_trust::Trust;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::DeserializeOwned;
use serde::de::Error as _;

use crate::duration::duration;
use crate::duration::optional_duration;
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
        // `gateway` was its name before 0.3.0
        let s3 = self.config.get("s3").or_else(|| self.config.get("gateway"));
        let keys = s3.and_then(|s3| s3.get("keys")).cloned();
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
    /// Shows who this is, if Oxia asks for it.
    #[serde(default, deserialize_with = "token")]
    token: Option<OxiaToken>,
    /// Without it, the connection isn't encrypted.
    tls: Option<ClientTls>,
}

/// What is in PEM files, not where they are.
#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ClientTls {
    /// Without it, the certificates count that the system trusts.
    #[serde(default, deserialize_with = "optional_pem")]
    ca: Option<String>,
    #[serde(default, deserialize_with = "optional_pem")]
    certificate: Option<String>,
    #[serde(default, deserialize_with = "optional_pem")]
    key: Option<String>,
}

/// Without the key.
impl fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTls").finish_non_exhaustive()
    }
}

impl Oxia {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        match &self.tls {
            Some(tls) if tls.certificate.is_some() != tls.key.is_some() => {
                Err("a `certificate` for Oxia needs its `key`, and the other way round")
            }
            _ => Ok(()),
        }
    }

    /// Has the connection with these options show the token that the config has now.
    pub(crate) fn apply(&self, running: &OxiaOptions) -> Result<(), Error> {
        let new = self.options();
        match (&running.token, &new.token) {
            (Some(token), Some(new)) => token.set(new),
            (None, None) => {}
            _ => return Err(Error::OxiaRestart),
        }
        if new.tls == running.tls { Ok(()) } else { Err(Error::OxiaRestart) }
    }

    pub(crate) fn options(&self) -> OxiaOptions {
        let mut options = OxiaOptions::new(&self.address);
        if let Some(namespace) = &self.namespace {
            options.namespace.clone_from(namespace);
        }
        options.token.clone_from(&self.token);
        options.tls = self.tls.as_ref().map(|ClientTls { ca, certificate, key }| OxiaTls {
            ca: ca.clone(),
            identity: certificate.clone().zip(key.clone()),
        });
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
    /// Left out once all parts use TLS.
    step: Option<Step>,
}

/// How far a cluster is on its way to TLS. See [`TlsStep`].
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
enum Step {
    AcceptBoth,
    Use,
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
            Some(certificates) => {
                trust.with_tls_step(certificates, self.tls_step()).map_err(Error::Certificates)
            }
            None => Ok(trust),
        }
    }

    /// Has `trust` show and trust the certificates of this from now on.
    pub(crate) fn apply(&self, trust: &Trust) -> Result<(), Error> {
        let certificates = self.certificates();
        let step = certificates.is_some().then(|| self.tls_step());
        if let Some(certificates) = certificates {
            trust.set_certificates(certificates).map_err(Error::Certificates)?;
        }
        if step == trust.tls_step() { Ok(()) } else { Err(Error::Restart) }
    }

    fn tls_step(&self) -> TlsStep {
        match self.tls.as_ref().and_then(|tls| tls.step) {
            Some(Step::AcceptBoth) => TlsStep::AcceptBoth,
            Some(Step::Use) => TlsStep::Use,
            None => TlsStep::Only,
        }
    }

    fn certificates(&self) -> Option<Certificates> {
        let ClusterTls { ca, certificate, key, .. } = self.tls.as_ref()?;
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

/// The bucket of an S3 server that has old data. Gateways and compactors have the same one.
#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Archive {
    endpoint: String,
    bucket: String,
    /// What the names of all its objects start with.
    #[serde(default = "archive_prefix")]
    prefix: String,
    region: Option<String>,
    access_key: String,
    secret_key: String,
    /// Whether the bucket is in the name of the host, and not in the path.
    #[serde(default)]
    bucket_in_host: bool,
    /// Who signs the certificate of the server, if it isn't somebody whom the system trusts.
    #[serde(default, deserialize_with = "optional_pem")]
    ca: Option<String>,
    /// How long a request may take at most.
    #[serde(default, deserialize_with = "optional_duration")]
    timeout: Option<Duration>,
    /// How old an object must be to go there. Without it, none does. Only for the compactor.
    #[serde(default, deserialize_with = "optional_duration")]
    pub(crate) after: Option<Duration>,
    /// How long data stays there after nobody needs it any more. Only for the compactor.
    #[serde(default, deserialize_with = "duration")]
    pub(crate) keep: Duration,
    /// For how long the compactor deletes nothing there after each start. Only for it.
    #[serde(default = "archive_wait", deserialize_with = "duration")]
    pub(crate) wait: Duration,
}

/// The least that `wait` may be: others look every ten minutes who has the archive.
const LEAST_WAIT: Duration = Duration::from_secs(60 * 60);

fn archive_wait() -> Duration {
    Duration::from_secs(24 * 60 * 60)
}

fn archive_prefix() -> String {
    "ouroblob/".to_owned()
}

/// Without the secret.
impl fmt::Debug for Archive {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Archive")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl Archive {
    pub(crate) fn check(&self) -> Result<(), &'static str> {
        if self.access_key.is_empty() || self.secret_key.is_empty() {
            return Err("the key of the archive can't be empty");
        }
        if self.prefix.starts_with('/') {
            return Err("the `prefix` of the archive can't start with a slash");
        }
        if self.timeout.is_some_and(|timeout| timeout < Duration::from_secs(1)) {
            return Err("the `timeout` of the archive must be at least `1s`");
        }
        if self.wait < LEAST_WAIT {
            return Err("the `wait` of the archive must be at least `1h`");
        }
        Ok(())
    }

    /// How to reach it, and how its names start. A request takes no longer than `timeout` if
    /// the config doesn't say it.
    pub(crate) fn options(&self, timeout: Duration) -> (BucketOptions, String) {
        let mut options =
            BucketOptions::new(&self.endpoint, &self.bucket, &self.access_key, &self.secret_key);
        if let Some(region) = &self.region {
            options.region.clone_from(region);
        }
        options.bucket_in_host = self.bucket_in_host;
        options.ca = self.ca.clone().map(String::into_bytes);
        options.within = self.timeout.unwrap_or(timeout);
        // So that there is time for another attempt
        options.patience = options.patience.min(options.within / 3);
        (options, self.prefix.clone())
    }

    /// Has requests use the key of this config from now on. It must be for the same place.
    pub(crate) fn apply(new: Option<&Self>, running: Option<&(BucketOptions, String)>) -> Result<(), Error> {
        match (new, running) {
            (None, None) => Ok(()),
            (Some(new), Some((options, prefix)))
                if (&new.endpoint, &new.bucket, &new.prefix)
                    == (&options.endpoint, &options.bucket, prefix) =>
            {
                options.key.set(&new.access_key, &new.secret_key);
                Ok(())
            }
            _ => Err(Error::Restart),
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

fn optional_pem<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    pem(deserializer).map(Some)
}

/// Reads a token, which is sent in a header.
fn token<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<OxiaToken>, D::Error> {
    let token = String::deserialize(deserializer)?;
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(D::Error::custom("the `token` for Oxia is empty, or has a character that can't be sent"));
    }
    Ok(Some(OxiaToken::new(token)))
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
