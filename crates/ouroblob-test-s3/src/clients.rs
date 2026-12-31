use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::io::AsyncRead;
use compio::io::AsyncWriteExt;
use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use compio::net::ToSocketAddrsAsync;
use compio::time::sleep;
use compio::time::timeout;
use futures_rustls::TlsConnector;
use futures_rustls::rustls;
use futures_rustls::rustls::ClientConfig;
use futures_rustls::rustls::RootCertStore;
use futures_rustls::rustls::pki_types::CertificateDer;
use futures_rustls::rustls::pki_types::ServerName;
use futures_rustls::rustls::pki_types::pem::PemObject;
use futures_util::AsyncReadExt as _;
use futures_util::AsyncWriteExt as _;
use hmac::Hmac;
use hmac::Mac;
use md5::Digest;
use md5::Md5;
use ouroblob_test_history::Answer;
use ouroblob_test_history::Condition;
use ouroblob_test_history::Content;
use ouroblob_test_history::Target;
use sha2::Sha256;
use time::OffsetDateTime;

/// The least bytes of each part of an upload but the last one.
const LEAST_PART: u64 = 5 << 20;
/// How long a client waits for an answer.
const PATIENCE: Duration = Duration::from_secs(30);
/// The tag of objects that are deleted when they are a day old.
pub const PASSING: (&str, &str) = ("passing", "yes");
/// Where pages come from that may use the bucket.
pub const ORIGIN: &str = "https://a.example";
/// What takes the place of other tags.
const NOTE: (&str, &str) = ("note", "new");
/// How often the addresses of the gateways are looked up.
const LOOK_UP: Duration = Duration::from_secs(1);
/// How many answers are remembered.
const ANSWERS: usize = 300;

/// Clients that speak S3 with some gateways, over a new connection for each request.
pub struct S3Clients {
    /// Where each gateway listens now. One that is started again can have another address.
    pub gateways: RefCell<Vec<Option<SocketAddr>>>,
    /// The bucket, which must be there.
    pub bucket: String,
    /// The public name of the key.
    pub access_key: String,
    /// The secret of the key.
    pub secret_key: String,
    /// How to encrypt connections, and the name that is in the certificate of each gateway.
    pub tls: Option<(TlsConnector, ServerName<'static>)>,
    /// Makes all choices.
    pub random: RefCell<fastrand::Rng>,
    /// Which version has an etag, of all that were ever sent.
    pub versions: RefCell<HashMap<String, u64>>,
    /// Whether objects get tags, and the bucket gets rules for them. Without that, they can use
    /// gateways of 0.1.0 too, and a cluster whose upgrade isn't finished.
    pub has_tags: bool,
    /// The last answers of the gateways, for whoever looks for what went wrong.
    pub answers: RefCell<VecDeque<String>>,
}

impl Debug for S3Clients {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Clients").field("gateways", &self.gateways).finish_non_exhaustive()
    }
}

/// An answer that has come to its end.
#[derive(Debug)]
pub struct Response {
    /// The status of HTTP.
    pub status: u16,
    /// In lower case.
    pub(crate) head: String,
    pub(crate) body: Vec<u8>,
}

impl Response {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(':')).map(str::trim)
    }

    /// Returns the texts of all elements with this name.
    pub fn texts(&self, element: &str) -> Vec<String> {
        let body = String::from_utf8_lossy(&self.body);
        let start = format!("<{element}>");
        let parts = body.split(&start).skip(1);
        parts.filter_map(|part| Some(part.split_once("</")?.0.replace("&quot;", "\""))).collect()
    }

    /// Returns the tags that it lists, as in the header of a request.
    pub(crate) fn query_of_tags(&self) -> String {
        let tags = self.texts("Key").into_iter().zip(self.texts("Value"));
        let mut tags: Vec<_> = tags.map(|(key, value)| format!("{key}={value}")).collect();
        // With the version first
        tags.sort_by(|one, other| other.cmp(one));
        tags.join("&")
    }

    /// Returns what the client hears of a change.
    fn answer(&self) -> Answer {
        let code = self.texts("Code").concat();
        match (self.status, code.as_str()) {
            (200 | 204, "") => Answer::Done,
            // Without an object, no etag can be right
            (412, _) | (404, "NoSuchKey") => Answer::Refused,
            (404, "NoSuchUpload") | (409 | 500.., _) => Answer::Unknown,
            // Such as that the bucket is gone, or that a signature is wrong
            (status, code) => Answer::Damaged(format!("{status} {code}")),
        }
    }
}

pub(crate) fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().fold(String::new(), |mut text, byte| {
        write!(text, "{byte:02x}").expect("a string takes everything");
        text
    })
}

pub(crate) fn encode(text: &str, kept: &str) -> String {
    text.bytes().fold(String::new(), |mut text, byte| {
        match char::from(byte) {
            plain if plain.is_ascii_alphanumeric() || kept.contains(plain) => text.push(plain),
            _ => write!(text, "%{byte:02X}").expect("a string takes everything"),
        }
        text
    })
}

impl S3Clients {
    /// Returns how to encrypt connections to a server with that name, whose certificate one of
    /// those in `ca` has signed, or is.
    ///
    /// # Panics
    ///
    /// When one of them is wrong.
    pub fn trust(ca: &str, name: &str) -> (TlsConnector, ServerName<'static>) {
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(ca.as_bytes()) {
            roots.add(certificate.expect("PEM")).expect("a certificate");
        }
        #[allow(deprecated, reason = "as in the gateway")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
        let config = config.expect("they fit").with_root_certificates(roots).with_no_client_auth();
        let name = name.to_owned().try_into().expect("the name of a server");
        (TlsConnector::from(Arc::new(config)), name)
    }

    /// Makes clients for a cluster that runs already, as the environment says, and returns the
    /// endpoints to [`follow`](Self::follow). If one begins with `https://`, all connections are
    /// encrypted, `OUROBLOB_CA` has the certificates to trust, and all gateways have the name in
    /// the first endpoint.
    ///
    /// # Panics
    ///
    /// When a variable is missing or wrong.
    pub fn from_environment(bucket: &str, seed: u64) -> (Self, Vec<String>) {
        let endpoints: String = variable("OUROBLOB_ENDPOINTS", None);
        let is_encrypted = endpoints.contains("https://");
        let plain = |endpoint: &str| {
            let endpoint = endpoint.trim().trim_end_matches('/');
            endpoint.trim_start_matches("https://").trim_start_matches("http://").to_owned()
        };
        let endpoints: Vec<_> = endpoints.split(',').map(plain).collect();
        let name = endpoints[0].rsplit_once(':').map_or("", |(name, _)| name);
        let clients = Self {
            gateways: RefCell::new(vec![None; variable("OUROBLOB_GATEWAYS", Some(endpoints.len()))]),
            bucket: bucket.to_owned(),
            access_key: variable("AWS_ACCESS_KEY_ID", None),
            secret_key: variable("AWS_SECRET_ACCESS_KEY", None),
            tls: is_encrypted.then(|| Self::trust(&variable::<String>("OUROBLOB_CA", None), name)),
            random: RefCell::new(fastrand::Rng::with_seed(seed)),
            versions: RefCell::default(),
            answers: RefCell::default(),
            has_tags: variable("OUROBLOB_TAGS", Some(1_u8)) > 0,
        };
        (clients, endpoints)
    }

    /// Looks up the addresses of the gateways again and again, and never ends. Each endpoint is
    /// a host and a port, and may have the addresses of several.
    ///
    /// Each address is the same gateway for good, so that it can't be taken for another one that
    /// knows less. A new one takes the place of one that is gone.
    pub async fn follow(&self, endpoints: &[String]) -> Infallible {
        let count = self.gateways.borrow().len();
        let mut places = HashMap::<SocketAddr, usize>::new();
        loop {
            let mut found = HashSet::new();
            for endpoint in endpoints {
                // It may have none right now
                if let Ok(addresses) = endpoint.to_socket_addrs_async().await {
                    found.extend(addresses);
                }
            }
            let mut now = vec![None; count];
            let (known, new): (Vec<_>, Vec<_>) =
                found.into_iter().partition(|address| places.contains_key(address));
            for address in known.into_iter().chain(new) {
                let free = || now.iter().position(Option::is_none);
                let Some(place) = places.get(&address).copied().or_else(free) else { continue };
                if now[place].is_none() {
                    now[place] = Some(address);
                    if places.insert(address, place).is_none() {
                        eprintln!("gateway {place} is at {address}");
                    }
                }
            }
            self.gateways.replace(now);
            sleep(LOOK_UP).await;
        }
    }

    /// Makes the bucket, unless it is there. If there are tags, objects with [`PASSING`] last a
    /// day in it, and pages of [`ORIGIN`] may use it. Returns whether that works in time.
    pub async fn make_bucket(&self, patience: Duration) -> bool {
        let (key, value) = PASSING;
        let expiry = format!(
            "<LifecycleConfiguration><Rule><ID>passing</ID><Status>Enabled</Status><Filter><Tag><Key>{key}</Key>\
             <Value>{value}</Value></Tag></Filter><Expiration><Days>1</Days></Expiration></Rule>\
             </LifecycleConfiguration>"
        );
        let cors = format!(
            "<CORSConfiguration><CORSRule><AllowedOrigin>{ORIGIN}</AllowedOrigin><AllowedMethod>GET\
             </AllowedMethod></CORSRule></CORSConfiguration>"
        );
        let mut steps = vec![(None, String::new())];
        if self.has_tags {
            steps.extend([(Some(("lifecycle", "")), expiry), (Some(("cors", "")), cors)]);
        }
        let end = Instant::now() + patience;
        for (query, body) in steps {
            loop {
                let sent = self.send(0, "PUT", "", query.as_slice(), &[], body.clone().into_bytes()).await;
                if sent.is_some_and(|sent| sent.status == 200 || sent.status == 409 && query.is_none()) {
                    break;
                }
                if Instant::now() >= end {
                    return false;
                }
                sleep(Duration::from_secs(1)).await;
            }
        }
        true
    }

    /// Replaces all tags of an object.
    pub(crate) async fn tag(&self, gateway: usize, name: &str, key: &str, value: &str) -> Option<Response> {
        let tag = format!("<Tag><Key>{key}</Key><Value>{value}</Value></Tag>");
        let body = format!("<Tagging><TagSet>{tag}</TagSet></Tagging>").into_bytes();
        self.send(gateway, "PUT", name, &[("tagging", "")], &[], body).await
    }

    /// Returns the header with the tags that a version of an object is written with. Some have
    /// none.
    fn tags(&self, version: u64) -> Vec<(&'static str, String)> {
        if !self.has_tags || !version.is_multiple_of(2) {
            return Vec::new();
        }
        let mut tags = format!("version={version}");
        if self.may_expire(version) {
            tags += &format!("&{}={}", PASSING.0, PASSING.1);
        }
        vec![("x-amz-tagging", tags)]
    }

    /// Reads the version of an object from its tags.
    async fn read_tags(&self, gateway: usize, name: &str) -> Answer {
        let response = self.send(gateway, "GET", name, &[("tagging", "")], &[], Vec::new()).await;
        let Some(response) = response else { return Answer::Unknown };
        match (response.status, response.texts("Code").concat().as_str()) {
            (200, _) => {}
            (404, "NoSuchKey") => return Answer::Found(None),
            (500.., _) => return Answer::Unknown,
            (status, code) => return Answer::Damaged(format!("{status} {code} for the tags")),
        }
        let tags = response.query_of_tags();
        let version = response.texts("Key").iter().position(|key| key == "version");
        match version.and_then(|index| response.texts("Value")[index].parse().ok()) {
            Some(version) if self.tags(version) == [("x-amz-tagging", tags.clone())] => {
                Answer::Found(Some(version))
            }
            // It has none, or somebody has replaced them: any version can be like that
            None if tags.is_empty() || tags == NOTE.0.to_owned() + "=" + NOTE.1 => Answer::Unknown,
            _ => Answer::Damaged(format!("nobody has written these tags: {tags}")),
        }
    }

    /// Sends a request about an object, or about the bucket if `name` is empty. Returns nothing
    /// if no whole answer comes.
    pub async fn send(
        &self,
        gateway: usize,
        method: &str,
        name: &str,
        query: &[(&str, &str)],
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Option<Response> {
        let start = Instant::now();
        let response = self.send_once(gateway, method, name, query, headers, body).await;
        let answer = response.as_ref().map_or_else(
            |reason| format!("no whole answer: {reason}"),
            |response| {
                let says = |element| {
                    if response.status < 300 { String::new() } else { response.texts(element).concat() }
                };
                format!("{} {} {}", response.status, says("Code"), says("Message"))
            },
        );
        let (at, took) = (OffsetDateTime::now_utc().time(), start.elapsed());
        let mut answers = self.answers.borrow_mut();
        answers.push_back(format!(
            "{at} gateway {gateway}: {method} {name:?} {query:?}: {answer}, after {took:?}"
        ));
        if answers.len() > ANSWERS {
            answers.pop_front();
        }
        response.ok()
    }

    async fn send_once(
        &self,
        gateway: usize,
        method: &str,
        name: &str,
        query: &[(&str, &str)],
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<Response, String> {
        let address = self.gateways.borrow().get(gateway).copied().flatten().ok_or("it isn't there")?;
        let host = address.to_string();
        let path = encode(&format!("/{}/{name}", self.bucket), "-_.~/");
        let mut query: Vec<_> =
            query.iter().map(|(name, value)| format!("{name}={}", encode(value, "-_.~"))).collect();
        query.sort();
        let query = query.join("&");

        // The signature
        let now = OffsetDateTime::now_utc();
        let date = format!("{:04}{:02}{:02}", now.year(), u8::from(now.month()), now.day());
        let time = format!("{date}T{:02}{:02}{:02}Z", now.hour(), now.minute(), now.second());
        let content =
            if self.below(2) == 0 { "UNSIGNED-PAYLOAD".to_owned() } else { hex(Sha256::digest(&body)) };
        let mut signed = vec![("host", &host), ("x-amz-content-sha256", &content), ("x-amz-date", &time)];
        signed.extend(
            headers.iter().filter(|(name, _)| name.starts_with("x-amz-")).map(|(name, value)| (*name, value)),
        );
        signed.sort();
        let names = signed.iter().map(|(name, _)| *name).collect::<Vec<_>>().join(";");
        let signed: String = signed.iter().map(|(name, value)| format!("{name}:{value}\n")).collect();
        let signed = format!("{method}\n{path}\n{query}\n{signed}\n{names}\n{content}");
        let scope = format!("{date}/any/s3/aws4_request");
        let text = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{}", hex(Sha256::digest(signed)));
        let mut key = format!("AWS4{}", self.secret_key).into_bytes();
        for part in [date.as_str(), "any", "s3", "aws4_request", &text] {
            let mac = Hmac::<Sha256>::new_from_slice(&key).expect("any length is fine");
            key = mac.chain_update(part).finalize().into_bytes().to_vec();
        }
        let signature = hex(key);

        let mut request = format!(
            "{method} {path}?{query} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\ncontent-length: {}\r\n\
             x-amz-date: {time}\r\nx-amz-content-sha256: {content}\r\nauthorization: AWS4-HMAC-SHA256 \
             Credential={}/{scope},SignedHeaders={names},Signature={signature}\r\n",
            body.len(),
            self.access_key
        );
        for (name, value) in headers {
            request += &format!("{name}: {value}\r\n");
        }
        let request = [format!("{request}\r\n").into_bytes(), body].concat();

        let exchange = async {
            let mut stream =
                TcpStream::connect(address).await.map_err(|error| format!("can't connect: {error}"))?;
            if let Some((tls, name)) = &self.tls {
                let stream = Box::pin(AsyncStream::new(stream));
                let stream = tls.connect(name.clone(), stream).await;
                let mut stream = stream.map_err(|error| format!("no TLS: {error}"))?;
                stream.write_all(&request).await.map_err(|error| format!("can't send: {error}"))?;
                stream.flush().await.map_err(|error| format!("can't send: {error}"))?;
                // `read_to_end` would clear all of its buffer again and again, which takes seconds
                let (mut answer, mut buffer) = (Vec::new(), vec![0; 256 << 10]);
                loop {
                    // It fails if the server doesn't say that this is the end
                    let read = stream.read(&mut buffer).await;
                    match read.map_err(|error| format!("can't read after {} bytes: {error}", answer.len()))? {
                        0 => return Ok(answer),
                        read => answer.extend_from_slice(&buffer[..read]),
                    }
                }
            }
            stream.write_all(Bytes::from(request)).await.0.map_err(|error| format!("can't send: {error}"))?;
            let (mut answer, mut buffer) = (Vec::new(), Vec::with_capacity(256 << 10));
            loop {
                buffer.clear();
                let (read, data) = stream.read(buffer).await.into();
                buffer = data;
                match read.map_err(|error| format!("can't read after {} bytes: {error}", answer.len()))? {
                    0 => return Ok::<_, String>(answer),
                    _ => answer.extend_from_slice(&buffer),
                }
            }
        };
        // Some clients go away before the answer, or while they still send
        let patience = if self.below(50) == 0 { Duration::from_micros(self.below(50_000)) } else { PATIENCE };
        let answer =
            timeout(patience, exchange).await.map_err(|_| format!("it took more than {patience:?}"))??;
        let cut = || format!("it ends after {} bytes", answer.len());
        let end = answer.windows(4).position(|end| end == b"\r\n\r\n").ok_or_else(cut)?;
        let head = String::from_utf8_lossy(&answer[..end]).to_ascii_lowercase();
        let status = head.split(' ').nth(1).and_then(|status| status.parse().ok()).ok_or_else(cut)?;
        let response = Response { status, head, body: answer[end + 4..].to_vec() };
        // It was cut off if there is less than it says
        let length = response.header("content-length").and_then(|length| length.parse().ok());
        let is_whole = method == "HEAD" || status == 204 || length == Some(response.body.len());
        if is_whole { Ok(response) } else { Err(cut()) }
    }

    /// Returns the etag of a version, and remembers it.
    fn etag(&self, content: Content) -> String {
        let hash = |range: Range<u64>| Md5::digest(content.bytes(range));
        let etag = match content.first_part {
            None => hex(hash(0..content.size)),
            Some(middle) => {
                let parts = [hash(0..middle), hash(middle..content.size)].concat();
                format!("{}-2", hex(Md5::digest(parts)))
            }
        };
        self.versions.borrow_mut().insert(etag.clone(), content.version);
        etag
    }

    /// Returns the version with an etag as it comes in an answer.
    fn version(&self, etag: &str) -> Result<u64, Answer> {
        let version = self.versions.borrow().get(etag.trim_matches('"')).copied();
        version.ok_or_else(|| Answer::Damaged(format!("nobody has written what has the etag {etag}")))
    }

    /// Returns what it means that an upload can't be completed with its parts, although each was
    /// confirmed. That is right only if another one with the same number was still `open`: it may
    /// have come after that.
    async fn changed_part(
        &self,
        gateway: usize,
        name: &str,
        upload: &[(&str, &str)],
        (parts, open): (&str, &[&str]),
    ) -> Answer {
        let other = hex(Md5::digest(b"something else"));
        let listed = self.send(gateway, "GET", name, upload, &[], Vec::new()).await;
        let Some(listed) = listed.filter(|listed| listed.status == 200) else {
            // Nobody knows which one it is
            return if open.is_empty() {
                Answer::Damaged("a part is another one than was confirmed".to_owned())
            } else {
                Answer::Unknown
            };
        };
        let (numbers, etags) = (listed.texts("PartNumber"), listed.texts("ETag"));
        let changed: Vec<_> = numbers
            .iter()
            .zip(etags.iter().map(|etag| etag.trim_matches('"')))
            .filter(|(_, etag)| !parts.contains(etag))
            .collect();
        let is_open = |(number, etag): &(&String, &str)| *etag == other && open.contains(&number.as_str());
        if numbers.len() == 2 && !changed.is_empty() && changed.iter().all(is_open) {
            return Answer::Unknown;
        }
        Answer::Damaged(format!(
            "the parts of an upload aren't those that were confirmed: {parts}, and others could only \
             come for {open:?}, but there are {numbers:?} {etags:?}"
        ))
    }

    fn condition(&self, condition: Condition) -> Vec<(&'static str, String)> {
        match condition {
            Condition::None => Vec::new(),
            Condition::Absent => vec![("if-none-match", "*".to_owned())],
            Condition::Is(version) => {
                vec![("if-match", format!("\"{}\"", self.etag(Content::of(version, LEAST_PART))))]
            }
        }
    }
}

impl Target for S3Clients {
    fn below(&self, limit: u64) -> u64 {
        self.random.borrow_mut().u64(..limit)
    }

    async fn sleep(&self, duration: Duration) {
        sleep(duration).await;
    }

    async fn write(&self, gateway: usize, name: &str, version: u64, condition: Condition) -> Option<Answer> {
        let content = Content::of(version, LEAST_PART);
        self.etag(content);
        let condition = self.condition(condition);
        let tags = self.tags(version);
        let Some(middle) = content.first_part else {
            let data = content.bytes(0..content.size);
            let headers = [condition, tags].concat();
            let response = self.send(gateway, "PUT", name, &[], &headers, data).await;
            return Some(response.map_or(Answer::Unknown, |response| response.answer()));
        };

        let response = self.send(gateway, "POST", name, &[("uploads", "")], &tags, Vec::new()).await?;
        let id = response.texts("UploadId").pop()?;
        // The parts, and the numbers for which another one may still come, as nobody has
        // confirmed it
        let (mut parts, mut open) = (String::new(), Vec::new());
        for (number, range) in [("1", 0..middle), ("2", middle..content.size)] {
            let query = [("partNumber", number), ("uploadId", &id)];
            let data = content.bytes(range);
            let etag = hex(Md5::digest(&data));
            if self.below(5) == 0 {
                // It is replaced by the right one
                let other = self.send(gateway, "PUT", name, &query, &[], b"something else".to_vec()).await;
                if other.is_none_or(|other| other.status != 200) {
                    open.push(number);
                }
            }
            // Through any gateway
            let any = self.below(self.gateways.borrow().len() as u64) as usize;
            let response = self.send(any, "PUT", name, &query, &[], data).await?;
            if response.status != 200 {
                return None;
            }
            parts += &format!("<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        let upload = [("uploadId", id.as_str())];
        if self.below(10) == 0 {
            self.send(gateway, "DELETE", name, &upload, &[], Vec::new()).await;
            return None;
        }

        // Without an answer, it asks again, also elsewhere
        let body = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>").into_bytes();
        let mut answer = Answer::Unknown;
        for attempt in 0..4 {
            let gateway =
                if attempt == 0 { gateway } else { self.below(self.gateways.borrow().len() as u64) as usize };
            let response = self.send(gateway, "POST", name, &upload, &condition, body.clone()).await;
            match response.map_or(Answer::Unknown, |response| response.answer()) {
                Answer::Unknown => sleep(Duration::from_millis(self.below(1000))).await,
                // The first try may have been done, and why the next one was refused
                Answer::Refused if attempt > 0 => break,
                Answer::Damaged(what) if what == "400 InvalidPart" => {
                    answer = self.changed_part(gateway, name, &upload, (&parts, &open)).await;
                    break;
                }
                other => {
                    answer = other;
                    break;
                }
            }
        }
        Some(answer)
    }

    async fn delete(&self, gateway: usize, name: &str, condition: Condition) -> Answer {
        let condition = self.condition(condition);
        let response = self.send(gateway, "DELETE", name, &[], &condition, Vec::new()).await;
        response.map_or(Answer::Unknown, |response| response.answer())
    }

    async fn read(&self, gateway: usize, name: &str) -> Answer {
        if self.has_tags && self.below(12) == 0 {
            // Of whatever version is there. It must not bring back one that is replaced meanwhile
            let sent = self.tag(gateway, name, NOTE.0, NOTE.1).await;
            if let Some(Answer::Damaged(wrong)) = sent.map(|sent| sent.answer()) {
                return Answer::Damaged(format!("{wrong} for new tags"));
            }
        }
        if self.has_tags && self.below(6) == 0 {
            return self.read_tags(gateway, name).await;
        }
        let method = if self.below(5) == 0 { "HEAD" } else { "GET" };
        let start = self.below(8);
        let end = start + self.below(1 << self.below(24));
        let has_range = method == "GET" && self.below(3) == 0;
        let range = if has_range { vec![("range", format!("bytes={start}-{end}"))] } else { Vec::new() };
        let response = self.send(gateway, method, name, &[], &range, Vec::new()).await;
        let Some(response) = response else { return Answer::Unknown };
        match (response.status, response.texts("Code").concat().as_str()) {
            (200 | 206, _) => {}
            (404, "NoSuchKey") => return Answer::Found(None),
            (404, _) if method == "HEAD" => return Answer::Found(None),
            (500.., _) => return Answer::Unknown,
            (status, code) => return Answer::Damaged(format!("{status} {code}")),
        }
        let version = match self.version(response.header("etag").unwrap_or_default()) {
            Ok(version) => version,
            Err(wrong) => return wrong,
        };
        let content = Content::of(version, LEAST_PART);
        let range = if has_range { start..content.size.min(end + 1) } else { 0..content.size };
        let is_right = match method {
            "HEAD" => response.header("content-length") == Some(&content.size.to_string()),
            _ => response.body == content.bytes(range.clone()),
        };
        if is_right {
            return Answer::Found(Some(version));
        }
        Answer::Damaged(format!("{method} {range:?} of {content:?} has {} bytes", response.body.len()))
    }

    fn may_expire(&self, version: u64) -> bool {
        self.has_tags && version.is_multiple_of(6)
    }

    async fn list(&self, gateway: usize, prefix: &str) -> Option<BTreeMap<String, u64>> {
        let limit = ["1", "3", "1000"][self.below(3) as usize];
        let (mut found, mut token) = (BTreeMap::new(), None::<String>);
        loop {
            let mut query = vec![("list-type", "2"), ("max-keys", limit), ("prefix", prefix)];
            query.extend(token.as_deref().map(|token| ("continuation-token", token)));
            let response = self.send(gateway, "GET", "", &query, &[], Vec::new()).await?;
            if response.status >= 500 {
                return None;
            }
            assert_eq!(response.status, 200, "{response:?}");
            for (name, etag) in response.texts("Key").into_iter().zip(response.texts("ETag")) {
                let is_next = found.last_key_value().is_none_or(|(last, _)| *last < name);
                assert!(is_next && name.starts_with(prefix), "{name} after {found:?}");
                found.insert(name, self.version(&etag).unwrap_or_else(|wrong| panic!("{wrong:?}")));
            }
            token = response.texts("NextContinuationToken").pop();
            if token.is_none() {
                return Some(found);
            }
        }
    }
}

/// Returns a variable of the environment, or what it is without it.
///
/// # Panics
///
/// When it makes no sense, or must be there and isn't.
pub fn variable<T: FromStr<Err: Debug>>(name: &str, default: Option<T>) -> T {
    match std::env::var(name) {
        Ok(value) => value.parse().unwrap_or_else(|error| panic!("{name}={value}: {error:?}")),
        Err(_) => default.unwrap_or_else(|| panic!("{name} must be set")),
    }
}
