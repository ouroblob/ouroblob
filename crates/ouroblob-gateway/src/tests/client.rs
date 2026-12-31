use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::num::NonZeroUsize;
use std::time::Duration;
use std::time::SystemTime;

use hyper::HeaderMap;
use hyper::Method;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;

use crate::AccessKey;
use crate::Server;
use crate::ServerOptions;
use crate::Store;
use crate::StoreError;
use crate::auth::ALGORITHM;
use crate::auth::Signer;
use crate::auth::hash_request;
use crate::encoding::Query;
use crate::encoding::decode_path;
use crate::encoding::encode_query;
use crate::encoding::iso8601;
use crate::memory::MemoryStore;

const SECRET_KEY: &str = "secret";

/// A server with a store in memory, and a client that signs its requests.
pub(crate) struct Client {
    pub(crate) server: Server,
}

/// What the server answers.
#[derive(Debug)]
pub(crate) struct Answer {
    pub(crate) status: u16,
    headers: Vec<(String, String)>,
    pub(crate) body: String,
}

impl Client {
    pub(crate) async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    /// Starts it with other options.
    pub(crate) async fn start_with(change: impl FnOnce(&mut ServerOptions)) -> Self {
        let store = MemoryStore::new();
        Self::start_on(async move || Ok(store.clone()), change).await
    }

    /// Starts it with another store.
    pub(crate) async fn start_on<S: Store>(
        open: impl AsyncFn() -> Result<S, StoreError> + Send + Sync + 'static,
        change: impl FnOnce(&mut ServerOptions),
    ) -> Self {
        let key = AccessKey::new("key", SECRET_KEY);
        let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![key]);
        options.threads = NonZeroUsize::new(1);
        options.domain = Some("s3.test".to_owned());
        change(&mut options);
        Self { server: Server::start(options, open).await.expect("starts") }
    }

    /// Sends a request with a signature, and `uri` as it is.
    pub(crate) fn send(&self, method: &str, uri: &str, headers: &[(&str, &str)], body: &str) -> Answer {
        self.send_at(SystemTime::now(), method, uri, headers, body)
    }

    /// Like [`send`](Self::send), by another clock.
    pub(crate) fn send_at(
        &self,
        now: SystemTime,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let time = iso8601(now).replace(['-', ':'], "");
        let time = format!("{}Z", time.split('.').next().expect("it has milliseconds"));
        let mut all = vec![("host", "localhost"), ("x-amz-date", &time)];
        if !headers.iter().any(|(name, _)| *name == "x-amz-content-sha256") {
            all.push(("x-amz-content-sha256", "UNSIGNED-PAYLOAD"));
        }
        all.retain(|(name, _)| !headers.iter().any(|(other, _)| other == name));
        all.extend_from_slice(headers);
        let mut map = HeaderMap::new();
        for (name, value) in &all {
            let value = HeaderValue::from_bytes(value.as_bytes()).expect("a value");
            map.append(HeaderName::try_from(*name).expect("a name"), value);
        }
        let mut names: Vec<_> = map.keys().map(HeaderName::as_str).collect();
        names.sort_unstable();
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let content = map["x-amz-content-sha256"].to_str().expect("text");
        let hash = hash_request(
            &Method::try_from(method).expect("a method"),
            &decode_path(path).expect("a path"),
            &Query::parse(query).expect("a query"),
            &map,
            &names,
            content,
        );
        let signature = Signer::new(SECRET_KEY, &time, "eu-west-1").sign(ALGORITHM, &hash);
        let date = &time[..8];
        let names = names.join(";");
        let authorization = format!(
            "{ALGORITHM} Credential=key/{date}/eu-west-1/s3/aws4_request,SignedHeaders={names},Signature={signature}"
        );
        all.push(("authorization", &authorization));
        self.send_unsigned(method, uri, &all, body)
    }

    /// Sends a request that is signed in its URL. `headers` are signed too.
    pub(crate) fn send_presigned(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let time = iso8601(SystemTime::now()).replace(['-', ':'], "");
        let time = format!("{}Z", time.split('.').next().expect("it has milliseconds"));
        let mut all = headers.to_vec();
        all.push(("host", "localhost"));
        all.sort_unstable();
        let names: Vec<_> = all.iter().map(|(name, _)| *name).collect();
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let query = format!(
            "{query}&X-Amz-Algorithm={ALGORITHM}&X-Amz-Credential=key%2F{}%2Feu-west-1%2Fs3%2Faws4_request\
             &X-Amz-Date={time}&X-Amz-Expires=60&X-Amz-SignedHeaders={}",
            &time[..8],
            encode_query(&names.join(";")),
        );
        let map = all.iter().map(|(name, value)| {
            (HeaderName::try_from(*name).expect("a name"), value.parse().expect("a value"))
        });
        let hash = hash_request(
            &Method::try_from(method).expect("a method"),
            &decode_path(path).expect("a path"),
            &Query::parse(&query).expect("a query"),
            &map.collect(),
            &names,
            "UNSIGNED-PAYLOAD",
        );
        let signature = Signer::new(SECRET_KEY, &time, "eu-west-1").sign(ALGORITHM, &hash);
        self.send_unsigned(method, &format!("{path}?{query}&X-Amz-Signature={signature}"), &all, body)
    }

    /// Sends a request as it is.
    pub(crate) fn send_unsigned(
        &self,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Answer {
        let mut request =
            format!("{method} {uri} HTTP/1.1\r\nconnection: close\r\ncontent-length: {}\r\n", body.len());
        for (name, value) in headers {
            request += &format!("{name}: {value}\r\n");
        }
        request += "\r\n";
        request += body;
        exchange(self.server.address(), &request)
    }
}

/// Sends a request, and reads the answer until the connection is closed.
fn exchange(address: SocketAddr, request: &str) -> Answer {
    let mut stream = TcpStream::connect(address).expect("connects");
    stream.set_read_timeout(Some(Duration::from_secs(20))).expect("sets it");
    stream.write_all(request.as_bytes()).expect("sends");
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).expect("reads");
    let answer = String::from_utf8(answer).expect("text");
    let (head, body) = answer.split_once("\r\n\r\n").expect("an answer");
    let mut lines = head.lines();
    let status = lines.next().and_then(|line| line.split(' ').nth(1)).expect("a status");
    let headers = lines.filter_map(|line| line.split_once(": "));
    let headers = headers.map(|(name, value)| (name.to_owned(), value.to_owned())).collect();
    Answer { status: status.parse().expect("a number"), headers, body: body.to_owned() }
}

impl Answer {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(found, _)| found == name).map(|(_, value)| value.as_str())
    }

    /// Returns the text of the first element with that name.
    pub(crate) fn text(&self, element: &str) -> Option<&str> {
        let (_, rest) = self.body.split_once(&format!("<{element}>"))?;
        rest.split_once(&format!("</{element}>")).map(|(text, _)| text)
    }

    /// Returns the status and the code of an error.
    pub(crate) fn error(&self) -> (u16, &str) {
        (self.status, self.text("Code").unwrap_or_default())
    }
}
