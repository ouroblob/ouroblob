use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use futures_rustls::rustls;
use futures_rustls::rustls::ClientConfig;
use futures_rustls::rustls::RootCertStore;
use futures_rustls::rustls::pki_types::CertificateDer;
use futures_rustls::rustls::pki_types::ServerName;
use futures_rustls::rustls::pki_types::pem::PemObject;
use hyper::Uri;
use hyper::header::HeaderValue;

use crate::Error;
use crate::connection::Connections;

/// Where Linux has the certificates that it trusts, in the order in which they are tried.
const SYSTEM_CERTIFICATES: [&str; 4] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/ssl/cert.pem",
];

/// Where a bucket is, and who uses it.
#[derive(Clone, PartialEq, Eq)]
pub struct BucketOptions {
    /// The address of the server, such as `https://s3.example.com` or
    /// `http://10.0.0.1:9000`.
    pub endpoint: String,
    /// The region that requests are signed for. Many servers take any.
    pub region: String,
    /// The name of the bucket.
    pub bucket: String,
    /// Whether the bucket is in the name of the host, as in `bucket.s3.example.com`, and
    /// not in the path.
    pub bucket_in_host: bool,
    /// The public name of the key.
    pub access_key: String,
    /// The secret of the key.
    pub secret_key: String,
    /// Who signs the certificate of the server, as in a PEM file. If not given, those that
    /// the system trusts.
    pub ca: Option<Vec<u8>>,
    /// How many requests run at the same time at most. More of them wait. Each has no more
    /// in memory than what it reads or writes.
    pub connections: usize,
    /// How long the server may do nothing.
    pub patience: Duration,
    /// How often a request is sent at most, if it fails.
    pub attempts: u32,
}

impl BucketOptions {
    /// Uses a bucket with a key, and the defaults for the rest.
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            region: "us-east-1".to_owned(),
            bucket: bucket.into(),
            bucket_in_host: false,
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            ca: None,
            connections: 16,
            patience: Duration::from_secs(20),
            attempts: 5,
        }
    }
}

/// Without the secret.
impl fmt::Debug for BucketOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BucketOptions")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key", &self.access_key)
            .finish_non_exhaustive()
    }
}

/// A bucket of an S3 server. Clones share the connections.
///
/// It stays on the thread that made it. A request that fails is sent again a few times,
/// and so is one without an answer. So the server can do it more than once, and also after
/// an error was returned here: whoever writes must take a new name for everything.
#[derive(Clone)]
pub struct Bucket(Rc<Inner>);

struct Inner {
    options: BucketOptions,
    /// What requests say as their host, and what their paths start with.
    host: HeaderValue,
    path: String,
    connections: Rc<Connections>,
}

impl fmt::Debug for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Bucket").field(&self.0.options).finish()
    }
}

impl Bucket {
    /// Makes a client. It connects when it is used first.
    ///
    /// # Errors
    ///
    /// When the options make no sense.
    pub async fn new(options: BucketOptions) -> Result<Self, Error> {
        let wrong = |reason: &str| Error::Options(format!("{reason}: {}", options.endpoint));
        let uri: Uri = options.endpoint.parse().map_err(|_| wrong("the endpoint is not a URL"))?;
        let is_encrypted = match uri.scheme_str() {
            Some("http") => false,
            Some("https") => true,
            _ => return Err(wrong("the endpoint must start with http:// or https://")),
        };
        if uri.path_and_query().is_some_and(|path| path != "/") {
            return Err(wrong("the endpoint can't have a path"));
        }
        let authority = uri.authority().filter(|authority| !authority.as_str().contains('@'));
        let authority = authority.ok_or_else(|| wrong("the endpoint has no valid host"))?;
        let name = &options.bucket;
        let is_plain = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_');
        if name.is_empty() || !name.bytes().all(is_plain) {
            return Err(Error::Options(format!("the bucket {name:?} has no valid name")));
        }
        if options.connections == 0 || options.attempts == 0 || options.patience.is_zero() {
            return Err(Error::Options("connections, attempts and patience can't be 0".to_owned()));
        }
        let (prefix, path) = match options.bucket_in_host {
            true => (format!("{name}."), "/".to_owned()),
            false => (String::new(), format!("/{name}/")),
        };
        let port = authority.port_u16();
        let default = if is_encrypted { 443 } else { 80 };
        let host = format!("{prefix}{}", authority.host());
        let header = match port.filter(|port| *port != default) {
            Some(port) => format!("{host}:{port}"),
            None => host.clone(),
        };
        let header = HeaderValue::try_from(header).map_err(|_| wrong("the endpoint has no valid host"))?;
        // An address of version 6 is in brackets
        let host = host.trim_start_matches('[').trim_end_matches(']').to_owned();
        let tls = match is_encrypted {
            false => None,
            true => {
                let name = ServerName::try_from(host.clone())
                    .map_err(|_| wrong("the endpoint has no valid host"))?;
                Some((client_config(options.ca.as_deref()).await?, name))
            }
        };
        let connections = Connections::new(host, port.unwrap_or(default), tls, options.connections);
        Ok(Self(Rc::new(Inner { host: header, path, connections: Rc::new(connections), options })))
    }
}

/// Returns how to check the certificate of the server.
async fn client_config(ca: Option<&[u8]>) -> Result<Arc<ClientConfig>, Error> {
    let mut pem = ca.map(<[u8]>::to_vec);
    for path in SYSTEM_CERTIFICATES {
        if pem.is_none() {
            pem = compio::fs::read(path).await.ok();
        }
    }
    let pem =
        pem.ok_or_else(|| Error::Options("the system has no certificates that it trusts".to_owned()))?;
    let mut roots = RootCertStore::empty();
    let certificates: Vec<_> = CertificateDer::pem_slice_iter(&pem).filter_map(Result::ok).collect();
    // Some are too old to be understood
    let (added, _) = roots.add_parsable_certificates(certificates);
    if added == 0 {
        return Err(Error::Options("there is no certificate to trust in the PEM file".to_owned()));
    }
    #[allow(deprecated, reason = "the other one needs more to be built")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| Error::Options(error.to_string()))?;
    let mut config = config.with_root_certificates(roots).with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}
