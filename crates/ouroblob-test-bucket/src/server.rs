use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Write;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;
use std::time::SystemTime;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::io::AsyncRead;
use compio::io::AsyncWriteExt;
use compio::net::TcpListener;
use compio::net::TcpStream;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_util::future::pending;
use ouroblob_signature::Query;
use ouroblob_signature::basic;
use ouroblob_signature::decode_path;
use ouroblob_signature::hex;
use sha2::Digest;
use sha2::Sha256;

/// How many entries a list has at most.
const PAGE: usize = 1000;

/// A server with one bucket, which runs on the thread that started it. Clones are the same.
#[derive(Clone)]
pub struct TestBucket {
    address: SocketAddr,
    state: Rc<State>,
}

impl fmt::Debug for TestBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TestBucket").field("address", &self.address).finish_non_exhaustive()
    }
}

struct State {
    objects: RefCell<BTreeMap<String, (Bytes, SystemTime)>>,
    uploads: RefCell<BTreeMap<(String, String), Upload>>,
    last_upload: Cell<u64>,
    /// How many requests are answered now, and the most that there were.
    running: Cell<usize>,
    most: Cell<usize>,
    asked: RefCell<Vec<Asked>>,
    #[allow(clippy::type_complexity, reason = "it is used once")]
    fault: RefCell<Box<dyn FnMut(&Asked) -> Fault>>,
}

struct Upload {
    started: SystemTime,
    parts: BTreeMap<u32, Bytes>,
}

/// What a client has asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asked {
    /// The method of HTTP.
    pub method: String,
    /// The name of the object, or empty.
    pub name: String,
    /// The query, as in the URL.
    pub query: String,
}

/// What goes wrong with a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Nothing.
    None,
    /// It isn't done, and the answer has this status and code.
    Refuse(u16, &'static str),
    /// It isn't done, and the connection is closed.
    Drop,
    /// It is done, but the connection is closed without an answer.
    Lose,
    /// It is done after a while, and answered.
    Late(Duration),
    /// It isn't done, and nothing is ever answered.
    Silent,
    /// It is done, and answered twice.
    Twice,
    /// It is done, but the connection is closed in the middle of the answer.
    Cut,
    /// It is done, but one byte of the answer is another one.
    Damage,
    /// It is done, but the answer says 200, and has an error.
    ErrorInAnswer,
}

/// The status, the headers besides the length, and the body.
type Answer = (u16, String, Bytes);

impl TestBucket {
    /// Starts it at an address. Port 0 is any that is free. It has any bucket that it is
    /// asked for, and takes any key.
    ///
    /// # Errors
    ///
    /// When it can't listen there.
    pub async fn start(address: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(address).await?;
        let state = Rc::new(State {
            objects: RefCell::default(),
            uploads: RefCell::default(),
            last_upload: Cell::default(),
            running: Cell::default(),
            most: Cell::default(),
            asked: RefCell::default(),
            fault: RefCell::new(Box::new(|_| Fault::None)),
        });
        let bucket = Self { address: listener.local_addr()?, state };
        let server = bucket.clone();
        spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let server = server.clone();
                spawn(async move { _ = server.serve(stream).await }).detach();
            }
        })
        .detach();
        Ok(bucket)
    }

    /// Returns where it listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Asks from now on for each request what goes wrong with it.
    pub fn fail(&self, fault: impl FnMut(&Asked) -> Fault + 'static) {
        *self.state.fault.borrow_mut() = Box::new(fault);
    }

    /// Returns what it was asked for since the last time, and forgets it.
    pub fn take_asked(&self) -> Vec<Asked> {
        self.state.asked.take()
    }

    /// Returns the most requests that it had at the same time.
    pub fn most_at_once(&self) -> usize {
        self.state.most.get()
    }

    /// Returns the names of its objects.
    pub fn names(&self) -> Vec<String> {
        self.state.objects.borrow().keys().cloned().collect()
    }

    /// Returns the data of an object.
    pub fn get(&self, name: &str) -> Option<Bytes> {
        self.state.objects.borrow().get(name).map(|(data, _)| data.clone())
    }

    /// Writes an object, or deletes it.
    pub fn set(&self, name: &str, data: Option<Bytes>) {
        let mut objects = self.state.objects.borrow_mut();
        match data {
            Some(data) => drop(objects.insert(name.to_owned(), (data, SystemTime::now()))),
            None => drop(objects.remove(name)),
        }
    }

    /// Returns how many uploads are neither finished nor aborted.
    pub fn uploads(&self) -> usize {
        self.state.uploads.borrow().len()
    }

    /// Answers the requests of a connection.
    async fn serve(&self, mut stream: TcpStream) -> io::Result<()> {
        let mut input = Vec::new();
        loop {
            // The head, and then the body
            let end = loop {
                if let Some(end) = input.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    break end;
                }
                if !read(&mut stream, &mut input).await? {
                    return Ok(());
                }
            };
            let head = String::from_utf8_lossy(&input[..end]).into_owned();
            let header = |wanted: &str| {
                let mut pairs = head.lines().filter_map(|line| line.split_once(": "));
                pairs.find(|(name, _)| name.eq_ignore_ascii_case(wanted)).map(|(_, value)| value)
            };
            let length = header("content-length").map_or(0, |length| length.parse().expect("a number"));
            input.drain(..end + 4);
            while input.len() < length {
                if !read(&mut stream, &mut input).await? {
                    return Ok(());
                }
            }
            let body = Bytes::from(input.drain(..length).collect::<Vec<_>>());
            let mut line = head.lines().next().unwrap_or_default().split(' ');
            let (method, uri) = (line.next().unwrap_or_default(), line.next().unwrap_or_default());
            let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
            let path = decode_path(path).unwrap_or_default();
            let name = path.trim_start_matches('/').split_once('/').map_or("", |(_, name)| name);
            let asked = Asked { method: method.into(), name: name.into(), query: query.into() };
            self.state.asked.borrow_mut().push(asked.clone());
            let running = self.state.running.get() + 1;
            self.state.running.set(running);
            self.state.most.set(self.state.most.get().max(running));

            let fault = (self.state.fault.borrow_mut())(&asked);
            if let Fault::Late(after) = fault {
                sleep(after).await;
            }
            let is_right = header("x-amz-content-sha256") == Some(&hex(Sha256::digest(&body)));
            let answer = match fault {
                Fault::Refuse(status, code) => Some(error(status, code)),
                Fault::Drop | Fault::Silent => None,
                _ if !is_right => Some(error(400, "XAmzContentSHA256Mismatch")),
                _ if header("if-none-match").is_some() && self.get(name).is_some() => {
                    Some(error(412, "PreconditionFailed"))
                }
                _ => Some(self.answer(&asked, header("range"), body)),
            };
            self.state.running.set(self.state.running.get() - 1);
            if fault == Fault::Silent {
                pending::<()>().await;
            }
            let Some((status, headers, body)) = answer.filter(|_| fault != Fault::Lose) else {
                return Ok(());
            };
            let (status, body) = match fault {
                Fault::ErrorInAnswer => (200, error(500, "InternalError").2),
                _ => (status, body),
            };
            let length = body.len();
            let mut output =
                format!("HTTP/1.1 {status} Any\r\ncontent-length: {length}\r\n{headers}\r\n").into_bytes();
            let start = output.len();
            // The length of a body that isn't sent
            if method == "HEAD" {
                let head = String::from_utf8(output).expect("text");
                output = head.replace("content-length: 0\r\n", "").into_bytes();
            }
            output.extend_from_slice(&body);
            match fault {
                Fault::Twice => output.extend_from_within(..),
                Fault::Cut => output.truncate(start.max(1) + length / 2 - usize::from(length == 0)),
                Fault::Damage if length > 0 => output[start + length / 2] ^= 1,
                _ => {}
            }
            stream.write_all(output).await.0?;
            if fault == Fault::Cut {
                return Ok(());
            }
        }
    }

    /// Does what is asked for.
    fn answer(&self, asked: &Asked, range: Option<&str>, body: Bytes) -> Answer {
        let State { objects, uploads, last_upload, .. } = &*self.state;
        let (mut objects, mut uploads) = (objects.borrow_mut(), uploads.borrow_mut());
        let query = Query::parse(&asked.query).unwrap_or_default();
        let get = |name| query.get(name).unwrap_or_default();
        let name = &asked.name;
        let key = (name.clone(), get("uploadId").to_owned());
        let ok = |body: String| (200, String::new(), Bytes::from(body));
        match (&*asked.method, query.has("uploadId"), query.has("uploads")) {
            ("PUT", true, _) => {
                let Some(upload) = uploads.get_mut(&key) else { return error(404, "NoSuchUpload") };
                let tag = format!("etag: \"{}\"\r\n", hex(Sha256::digest(&body)));
                upload.parts.insert(get("partNumber").parse().unwrap_or_default(), body);
                (200, tag, Bytes::new())
            }
            ("POST", true, _) => {
                let Some(upload) = uploads.get(&key) else { return error(404, "NoSuchUpload") };
                let text = String::from_utf8_lossy(&body);
                let mut data = Vec::new();
                for part in text.split("<Part>").skip(1) {
                    let field = |name: &str| {
                        let (_, rest) = part.split_once(&format!("<{name}>"))?;
                        rest.split_once("</").map(|(text, _)| text.replace("&quot;", ""))
                    };
                    let number = field("PartNumber").and_then(|number| number.parse::<u32>().ok());
                    let part = number.and_then(|number| upload.parts.get(&number));
                    match part {
                        Some(part) if field("ETag") == Some(hex(Sha256::digest(part))) => data.extend(part),
                        _ => return error(400, "InvalidPart"),
                    }
                }
                uploads.remove(&key);
                objects.insert(name.clone(), (data.into(), SystemTime::now()));
                ok("<CompleteMultipartUploadResult><ETag>a</ETag></CompleteMultipartUploadResult>".to_owned())
            }
            ("DELETE", true, _) => match uploads.remove(&key) {
                Some(_) => (204, String::new(), Bytes::new()),
                None => error(404, "NoSuchUpload"),
            },
            ("POST", _, true) => {
                last_upload.set(last_upload.get() + 1);
                let id = last_upload.get().to_string();
                let upload = Upload { started: SystemTime::now(), parts: BTreeMap::new() };
                uploads.insert((name.clone(), id.clone()), upload);
                let body = "InitiateMultipartUploadResult";
                ok(format!("<{body}><UploadId>{id}</UploadId></{body}>"))
            }
            ("GET", _, true) => {
                let after = (get("key-marker").to_owned(), get("upload-id-marker").to_owned());
                let found = uploads.iter().filter(|((name, _), _)| name.starts_with(get("prefix")));
                let found: Vec<_> = found.filter(|(key, _)| **key > after).take(PAGE + 1).collect();
                let mut text = format!("<IsTruncated>{}</IsTruncated>", found.len() > PAGE);
                for ((name, id), upload) in found.iter().take(PAGE) {
                    let time = iso8601(upload.started);
                    write!(
                        text,
                        "<Upload><Key>{name}</Key><UploadId>{id}</UploadId><Initiated>{time}</Initiated></Upload>"
                    )
                    .expect("a string takes everything");
                }
                if let Some(((name, id), _)) = found.get(PAGE - 1) {
                    let (key, upload) = ("NextKeyMarker", "NextUploadIdMarker");
                    write!(text, "<{key}>{name}</{key}><{upload}>{id}</{upload}>")
                        .expect("a string takes everything");
                }
                ok(format!("<ListMultipartUploadsResult>{text}</ListMultipartUploadsResult>"))
            }
            ("GET", ..) if name.is_empty() => {
                let (prefix, after) = (get("prefix"), get("start-after"));
                let found = objects.iter().filter(|(name, _)| name.starts_with(prefix) && &***name > after);
                let found: Vec<_> = found.take(PAGE + 1).collect();
                let mut text = format!("<IsTruncated>{}</IsTruncated>", found.len() > PAGE);
                for (name, (data, written)) in found.iter().take(PAGE) {
                    let (size, time) = (data.len(), iso8601(*written));
                    write!(
                        text,
                        "<Contents><Key>{name}</Key><LastModified>{time}</LastModified><Size>{size}</Size></Contents>"
                    )
                    .expect("a string takes everything");
                }
                ok(format!("<ListBucketResult>{text}</ListBucketResult>"))
            }
            ("PUT", ..) => {
                objects.insert(name.clone(), (body, SystemTime::now()));
                (200, "etag: \"a\"\r\n".to_owned(), Bytes::new())
            }
            ("DELETE", ..) => {
                objects.remove(name);
                (204, String::new(), Bytes::new())
            }
            ("HEAD", ..) => match objects.get(name) {
                Some((data, _)) => (200, format!("content-length: {}\r\n", data.len()), Bytes::new()),
                None => (404, "content-length: 9\r\n".to_owned(), Bytes::new()),
            },
            ("GET", ..) => {
                let Some((data, _)) = objects.get(name) else { return error(404, "NoSuchKey") };
                let range = range.and_then(|range| range.strip_prefix("bytes=")?.split_once('-'));
                let Some((first, last)) = range else { return (200, String::new(), data.clone()) };
                let (first, last): (usize, usize) =
                    (first.parse().expect("a number"), last.parse().expect("a number"));
                if first >= data.len() {
                    return error(416, "InvalidRange");
                }
                let end = data.len().min(last + 1);
                let header = format!("content-range: bytes {first}-{}/{}\r\n", end - 1, data.len());
                (206, header, data.slice(first..end))
            }
            _ => error(501, "NotImplemented"),
        }
    }
}

/// Reads more, and returns whether there was any.
async fn read(stream: &mut TcpStream, input: &mut Vec<u8>) -> io::Result<bool> {
    let BufResult(result, buffer) = stream.read(Vec::with_capacity(64 << 10)).await;
    input.extend_from_slice(&buffer);
    Ok(result? > 0)
}

fn error(status: u16, code: &str) -> Answer {
    let body = format!("<Error><Code>{code}</Code><Message>a test wants it</Message></Error>");
    (status, String::new(), body.into())
}

fn iso8601(time: SystemTime) -> String {
    let time = basic(time);
    let part = |from: usize, to: usize| &time[from..to];
    let (date, clock) = ((part(0, 4), part(4, 6), part(6, 8)), (part(9, 11), part(11, 13), part(13, 15)));
    format!("{}-{}-{}T{}:{}:{}.000Z", date.0, date.1, date.2, clock.0, clock.1, clock.2)
}
