use std::cell::Cell;
use std::cell::RefCell;
use std::fmt;
use std::future::poll_fn;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::ops::Range;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use bytes::Bytes;
use compio::time::sleep;
use futures_rustls::rustls;
use futures_rustls::rustls::ClientConfig;
use futures_rustls::rustls::RootCertStore;
use futures_rustls::rustls::pki_types::CertificateDer;
use futures_rustls::rustls::pki_types::ServerName;
use futures_rustls::rustls::pki_types::pem::PemObject;
use futures_util::future::Either;
use futures_util::future::select;
use hyper::HeaderMap;
use hyper::Method;
use hyper::Request;
use hyper::StatusCode;
use hyper::Uri;
use hyper::body::Body;
use hyper::header::AUTHORIZATION;
use hyper::header::CONTENT_LENGTH;
use hyper::header::CONTENT_RANGE;
use hyper::header::HOST;
use hyper::header::HeaderValue;
use hyper::header::IF_NONE_MATCH;
use hyper::header::RANGE;
use ouroblob_signature::ALGORITHM;
use ouroblob_signature::Query;
use ouroblob_signature::Signer;
use ouroblob_signature::basic;
use ouroblob_signature::encode_path;
use ouroblob_signature::hash_request;
use ouroblob_signature::hex;
use serde::Deserialize;
use sha2::Digest;
use sha2::Sha256;

use crate::Error;
use crate::connection::Connections;
use crate::connection::RequestBody;

/// The most that is read of an answer without data.
pub(crate) const MAX_TEXT: u64 = 8 << 20;
/// How slow the server may be on average, in bytes per second.
const MIN_RATE: u64 = 64 << 10;
/// How long to wait before a request is sent again, at most: twice as long each time.
const FIRST_PAUSE: Duration = Duration::from_millis(100);
const MAX_PAUSE: Duration = Duration::from_secs(5);
/// How long the server may take for what is known to take long.
const LONG: Duration = Duration::from_secs(10 * 60);
/// After how many times the patience without any answer nobody waits for the server any more.
const SILENT_AFTER: u32 = 3;
/// How much of what the server says goes into an error.
const MAX_MESSAGE: usize = 300;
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
    /// The key that requests are signed with.
    pub key: SharedKey,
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
    /// How long a request takes at most in all, with all attempts, and with waiting until
    /// others are done. One that writes a lot has more time.
    pub within: Duration,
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
            key: SharedKey::new(access_key, secret_key),
            ca: None,
            connections: 16,
            patience: Duration::from_secs(20),
            attempts: 5,
            within: Duration::from_secs(120),
        }
    }
}

/// Without the secret.
impl fmt::Debug for BucketOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BucketOptions")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

/// A key that can change while it is used. Clones are the same one, also in other threads.
#[derive(Clone)]
pub struct SharedKey(Arc<RwLock<(String, String)>>);

impl SharedKey {
    /// Makes one with a public name and a secret.
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self(Arc::new(RwLock::new((access_key.into(), secret_key.into()))))
    }

    /// Signs all requests with another key from now on.
    pub fn set(&self, access_key: impl Into<String>, secret_key: impl Into<String>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = (access_key.into(), secret_key.into());
    }

    fn get(&self) -> (String, String) {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl PartialEq for SharedKey {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for SharedKey {}

/// Without the secret.
impl fmt::Debug for SharedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedKey").field(&self.get().0).finish()
    }
}

/// A bucket of an S3 server. Clones share the connections.
///
/// It stays on the thread that made it. A request that fails is sent again a few times,
/// and so is one without an answer. So the server can do it more than once, and also after
/// an error was returned here: whoever writes must take a new name for everything.
///
/// Once the server has not answered at all for a while, requests fail at once, and it is tried
/// again only now and then.
#[derive(Clone)]
pub struct Bucket(Rc<Inner>);

struct Inner {
    options: BucketOptions,
    /// The address of the server, always written in the same way.
    endpoint: String,
    /// What requests say as their host, and what their paths start with.
    host: HeaderValue,
    path: String,
    connections: Rc<Connections>,
    /// Since when there was no answer, and until when nobody asks for one.
    silent_since: Cell<Option<Instant>>,
    silent_until: Cell<Option<Instant>>,
}

impl fmt::Debug for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Bucket").field(&self.0.options).finish()
    }
}

/// What to ask the server for.
#[derive(Default)]
pub(crate) struct Call<'a> {
    pub(crate) method: Method,
    /// The name of an object, or empty for the bucket.
    pub(crate) name: &'a str,
    pub(crate) query: &'a [(&'a str, &'a str)],
    pub(crate) range: Option<Range<u64>>,
    pub(crate) body: &'a [Bytes],
    /// The most that the body of the answer may have.
    pub(crate) limit: u64,
    /// Whether to ask again if the object isn't there. Some servers need a while until all
    /// of them know it.
    pub(crate) must_exist: bool,
    /// Whether the server may take minutes for it.
    pub(crate) takes_long: bool,
    /// Whether it must replace nothing. Not all servers know that.
    pub(crate) is_new: bool,
}

pub(crate) struct Answer {
    pub(crate) headers: HeaderMap,
    pub(crate) body: Bytes,
}

/// Why one attempt has failed, and whether another one can help.
struct Failure {
    error: Error,
    is_final: bool,
}

/// What the server says about an error.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct ErrorBody {
    code: String,
    message: String,
}

impl Bucket {
    /// Makes a client. It connects when it is used first.
    ///
    /// # Errors
    ///
    /// When the options make no sense.
    pub async fn new(options: BucketOptions) -> Result<Self, Error> {
        // There can be a key before an `@`
        let shown = if options.endpoint.contains('@') { "it has an `@`" } else { &options.endpoint };
        let wrong = |reason: &str| Error::Options(format!("{reason}: {shown}"));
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
        let suffix = port.filter(|port| *port != default).map(|port| format!(":{port}")).unwrap_or_default();
        let server = authority.host().to_ascii_lowercase();
        let endpoint = format!("{}://{server}{suffix}", if is_encrypted { "https" } else { "http" });
        let host = format!("{prefix}{server}");
        let header = HeaderValue::try_from(format!("{host}{suffix}"))
            .map_err(|_| wrong("the endpoint has no valid host"))?;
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
        Ok(Self(Rc::new(Inner {
            endpoint,
            host: header,
            path,
            connections: Rc::new(connections),
            silent_since: Cell::default(),
            silent_until: Cell::default(),
            options,
        })))
    }

    /// Returns the address of the server, always written in the same way.
    pub fn endpoint(&self) -> &str {
        &self.0.endpoint
    }

    /// Reads a range of an object, or less if it ends before.
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] when there is no such object. As some servers need a while until
    /// they know what was just written, this means only that it is not there now.
    pub async fn read(&self, name: &str, range: Range<u64>) -> Result<Bytes, Error> {
        let Some(length) = range.end.checked_sub(range.start).filter(|length| *length > 0) else {
            return Ok(Bytes::new());
        };
        let call =
            Call { name, range: Some(range.clone()), limit: length, must_exist: true, ..Call::default() };
        match self.send(call).await {
            Ok(answer) => Ok(answer.body),
            // It ends before the range
            Err(Error::Refused { status: 416, .. }) => Ok(Bytes::new()),
            Err(error) => Err(error),
        }
    }

    /// Returns the length of an object, or nothing if it isn't there now.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn length(&self, name: &str) -> Result<Option<u64>, Error> {
        match self.send(Call { method: Method::HEAD, name, ..Call::default() }).await {
            Ok(answer) => {
                let length = answer.headers.get(CONTENT_LENGTH).and_then(|length| length.to_str().ok());
                let unknown = || Error::Unavailable("the server doesn't say how long it is".to_owned());
                length.and_then(|length| length.parse().ok()).ok_or_else(unknown).map(Some)
            }
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Writes a small object at once.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used. It may be written all the same, also
    /// later.
    pub async fn write(&self, name: &str, data: Bytes) -> Result<(), Error> {
        let call = Call { method: Method::PUT, name, body: &[data], limit: MAX_TEXT, ..Call::default() };
        self.send(call).await.map(drop)
    }

    /// Deletes an object. One that is gone already is fine.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used. It may be deleted all the same, also
    /// later.
    pub async fn delete(&self, name: &str) -> Result<(), Error> {
        let call = Call { method: Method::DELETE, name, limit: MAX_TEXT, ..Call::default() };
        match self.send(call).await {
            Ok(_) | Err(Error::NotFound(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Sends a request until it has an answer that is no error, or another attempt can't
    /// help.
    pub(crate) async fn send(&self, call: Call<'_>) -> Result<Answer, Error> {
        let Inner { options, connections, silent_until, .. } = &*self.0;
        // It covers the body, so damage on the way is noticed there
        let mut hash = Sha256::new();
        call.body.iter().for_each(|piece| hash.update(piece));
        let content = hex(hash.finalize());
        let silent = || Error::Unavailable("the server doesn't answer".to_owned());
        let last = RefCell::new(None);
        let attempts = async {
            let (mut pause, mut attempt) = (FIRST_PAUSE, 1);
            loop {
                // After that, one more without an answer is enough
                if silent_until.get().is_some_and(|until| Instant::now() < until) {
                    return Err(silent());
                }
                let Some(permit) = connections.permit().await else { return Err(silent()) };
                let failure = match self.attempt(&call, &content).await {
                    Ok(answer) => return Ok(answer),
                    Err(failure) => failure,
                };
                drop(permit);
                let is_silent = silent_until.get().is_some_and(|until| Instant::now() < until);
                if failure.is_final || attempt == options.attempts || is_silent {
                    return Err(failure.error);
                }
                last.replace(Some(failure.error));
                attempt += 1;
                // Not all clients at the same time
                let seed = RandomState::new().hash_one(attempt);
                sleep(pause.mul_f64(0.5 + fastrand::Rng::with_seed(seed).f64())).await;
                pause = (pause * 2).min(MAX_PAUSE);
            }
        };
        let size: usize = call.body.iter().map(Bytes::len).sum();
        let extra = if call.takes_long { LONG } else { Duration::from_secs(size as u64 / MIN_RATE) };
        // What is there in the last moment counts. `timeout` would look at the two in a random order
        match select(pin!(attempts), pin!(sleep(options.within + extra))).await {
            Either::Left((result, _)) => result,
            Either::Right(_) => Err(last.take().unwrap_or_else(silent)),
        }
    }

    /// Sends a request once, and reads all of the answer.
    async fn attempt(&self, call: &Call<'_>, content: &str) -> Result<Answer, Failure> {
        let Inner { options, host, path, connections, silent_since, silent_until, .. } = &*self.0;
        let again = |reason: String| Failure { error: Error::Unavailable(reason), is_final: false };

        // Make the request, and sign it
        let path = format!("{path}{}", call.name);
        let query = Query::from_iter(call.query.iter().map(|(name, value)| (*name, *value)));
        let uri = match call.query {
            [] => encode_path(&path),
            _ => format!("{}?{query}", encode_path(&path)),
        };
        let time = basic(SystemTime::now());
        let value = |text: &str| {
            let wrong = |_| Error::Options("the key has other characters than a header can".to_owned());
            HeaderValue::try_from(text).map_err(wrong).map_err(|error| Failure { error, is_final: true })
        };
        let mut headers = HeaderMap::new();
        headers.insert(HOST, host.clone());
        headers.insert("x-amz-content-sha256", value(content)?);
        headers.insert("x-amz-date", value(&time)?);
        let mut signed = vec!["host", "x-amz-content-sha256", "x-amz-date"];
        if call.is_new {
            headers.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        if let Some(range) = &call.range {
            headers.insert(RANGE, value(&format!("bytes={}-{}", range.start, range.end - 1))?);
            signed.insert(1, "range");
        }
        let hash = hash_request(&call.method, &path, &query, &headers, &signed, content);
        let (access_key, secret_key) = options.key.get();
        let signature = Signer::new(&secret_key, &time, &options.region).sign(ALGORITHM, &hash);
        let mut authorization = value(&format!(
            "{ALGORITHM} Credential={access_key}/{}/{}/s3/aws4_request,SignedHeaders={},Signature={signature}",
            &time[..8],
            options.region,
            signed.join(";"),
        ))?;
        authorization.set_sensitive(true);
        headers.insert(AUTHORIZATION, authorization);
        let progress = Rc::new(Cell::new(Instant::now()));
        let body = RequestBody::new(call.body, progress.clone());
        let wanted = call.range.as_ref().map_or(0, |range| range.end - range.start);
        let size = body.size_hint().lower() + wanted;
        let mut request = Request::new(body);
        *request.method_mut() = call.method.clone();
        *request.uri_mut() = uri.parse().expect("everything else is encoded");
        *request.headers_mut() = headers;

        // Send it, and read the answer
        let exchange = async {
            let mut connection = connections.connect().await.map_err(|error| error.to_string())?;
            progress.set(Instant::now());
            let answer = connection.sender.send_request(request).await.map_err(|error| error.to_string())?;
            let (head, mut body) = answer.into_parts();
            let limit = if head.status.is_success() { call.limit } else { MAX_TEXT };
            let expected = body.size_hint().exact().unwrap_or_default().min(limit);
            let mut data = Vec::with_capacity(expected as usize);
            while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                progress.set(Instant::now());
                if let Ok(piece) = frame.map_err(|error| error.to_string())?.into_data() {
                    if (data.len() + piece.len()) as u64 > limit {
                        return Err("the server sends more than it was asked for".to_owned());
                    }
                    data.extend_from_slice(&piece);
                }
            }
            connections.keep(connection);
            Ok((head.status, head.headers, Bytes::from(data)))
        };
        let (patience, extra) = match call.takes_long {
            true => (options.patience * 3, LONG),
            false => (options.patience, Duration::ZERO),
        };
        let stuck = async {
            while let Some(left) = patience.checked_sub(progress.get().elapsed()) {
                sleep(left.max(Duration::from_millis(1))).await;
            }
        };
        let too_long = patience + extra + Duration::from_secs(size / MIN_RATE);
        let start = Instant::now();
        let (exchange, stuck) = (pin!(exchange), pin!(stuck));
        let done = match select(select(exchange, stuck), pin!(sleep(too_long))).await {
            Either::Left((Either::Left((result, _)), _)) => result,
            _ => Err("the server doesn't answer".to_owned()),
        };
        let (status, headers, body) = match done {
            Ok(answer) => {
                silent_since.set(None);
                silent_until.set(None);
                answer
            }
            Err(reason) => {
                let since = silent_since.get().unwrap_or(start);
                silent_since.set(Some(since));
                if since.elapsed() >= options.patience * SILENT_AFTER && !call.takes_long {
                    silent_until.set(Some(Instant::now() + options.patience));
                    connections.refuse_waiting();
                }
                return Err(again(reason));
            }
        };

        // Understand it
        if !status.is_success() {
            let ErrorBody { code, message } = error_of(&body);
            // The answer to HEAD has no code. Any other without one is not from an S3 server
            let is_named = code == "NoSuchKey" || code.is_empty() && call.method == Method::HEAD;
            if status == StatusCode::NOT_FOUND && is_named {
                let error = Error::NotFound(call.name.to_owned());
                return Err(Failure { error, is_final: !call.must_exist });
            }
            // It can't read the body, or found damage in it
            let is_damaged = matches!(
                &*code,
                "RequestTimeout" | "BadDigest" | "IncompleteBody" | "XAmzContentSHA256Mismatch"
            );
            let is_busy = matches!(status, StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS)
                || status == StatusCode::NOT_FOUND && code.is_empty();
            if status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED || is_busy || is_damaged {
                return Err(again(format!("{status} {code}: {message}")));
            }
            let error = Error::Refused { status: status.as_u16(), code, message };
            return Err(Failure { error, is_final: true });
        }
        // It can find an error once it has begun to answer
        let ErrorBody { code, message } = error_of(&body);
        if call.method == Method::POST && !code.is_empty() {
            return Err(again(format!("{code}: {message}")));
        }
        if let Some(range) = &call.range {
            // Otherwise it is the answer to something else, or only a part of it
            let is_right = headers.get(CONTENT_RANGE).is_some_and(|value| {
                let parse = || {
                    let (found, total) = value.to_str().ok()?.strip_prefix("bytes ")?.split_once('/')?;
                    let (first, last) = found.split_once('-')?;
                    let (first, last) = (first.parse::<u64>().ok()?, last.parse::<u64>().ok()?);
                    let end = last.checked_add(1)?;
                    let is_all = end == range.end || total.parse() == Ok(end);
                    Some(first == range.start && is_all && end.checked_sub(first)? == body.len() as u64)
                };
                parse().unwrap_or(false)
            });
            if status != StatusCode::PARTIAL_CONTENT || !is_right {
                return Err(again("the server sends another range than it was asked for".to_owned()));
            }
        }
        Ok(Answer { headers, body })
    }
}

/// Reads what the server says about an error, if it says something. It is short, and in one
/// line.
fn error_of(body: &Bytes) -> ErrorBody {
    let ErrorBody { code, message } = parse(body).unwrap_or_default();
    let short = |text: String| {
        let text = text.chars().map(|letter| if letter.is_control() { ' ' } else { letter });
        text.take(MAX_MESSAGE).collect::<String>()
    };
    ErrorBody { code: short(code), message: short(message) }
}

/// Reads an answer in XML.
pub(crate) fn parse<T: for<'a> Deserialize<'a>>(body: &Bytes) -> Result<T, Error> {
    let wrong = |_| Error::Unavailable("the server doesn't answer as S3 does".to_owned());
    quick_xml::de::from_str(str::from_utf8(body).unwrap_or_default()).map_err(wrong)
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

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/bucket.rs"]
mod tests;

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/hostile.rs"]
mod hostile;
