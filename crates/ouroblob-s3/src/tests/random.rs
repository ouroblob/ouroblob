//! Requests that say anything.

use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::SocketAddr;
use std::net::TcpStream;
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use hyper::HeaderMap;
use hyper::Method;
use hyper::header::HeaderName;
use hyper::header::HeaderValue;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use sha2::Digest;
use sha2::Sha256;

use crate::AccessKey;
use crate::Object;
use crate::Server;
use crate::ServerCertificate;
use crate::ServerOptions;
use crate::Store;
use crate::Upload;
use crate::Writer;
use crate::WriterOptions;
use crate::auth;
use crate::auth::ALGORITHM;
use crate::auth::ChunkSigner;
use crate::auth::Keys;
use crate::auth::Signer;
use crate::auth::hash_request;
use crate::checksum::Checksum;
use crate::encoding;
use crate::encoding::Query;
use crate::encoding::encode_path;
use crate::encoding::encode_query;
use crate::encoding::hex;
use crate::encoding::iso8601;
use crate::gateway::Address;
use crate::memory::MemoryStore;
use crate::object_read;
use crate::object_write;
use crate::payload::Chunks;

const SECRET_KEY: &str = "secret";
/// What reading a request without its body may allocate.
const MOST_BYTES: usize = 1 << 20;

const PATHS: [&str; 8] =
    ["/", "/bucket", "/bucket/", "/bucket/a.b/c", "/bucket/parts", "/bucket/new", "/other/a", "/other"];
const METHODS: [&str; 7] = ["GET", "GET", "HEAD", "PUT", "POST", "DELETE", "OPTIONS"];
const PARAMETERS: [&str; 39] = [
    "X-Amz-Algorithm",
    "X-Amz-Date",
    "X-Amz-Expires",
    "acl",
    "attributes",
    "continuation-token",
    "cors",
    "delete",
    "delimiter",
    "encoding-type",
    "fetch-owner",
    "key-marker",
    "lifecycle",
    "list-type",
    "location",
    "marker",
    "max-buckets",
    "max-keys",
    "max-parts",
    "max-uploads",
    "part-number-marker",
    "partNumber",
    "policy",
    "prefix",
    "response-content-type",
    "response-expires",
    "start-after",
    "tagging",
    "upload-id-marker",
    "uploadId",
    "uploads",
    "version-id-marker",
    "versionId",
    "versioning",
    "versions",
    "x-amz-acl",
    "x-amz-meta-a",
    "x-id",
    "x",
];
const HEADERS: [&str; 38] = [
    "access-control-request-headers",
    "access-control-request-method",
    "cache-control",
    "content-encoding",
    "content-md5",
    "content-type",
    "expect",
    "expires",
    "if-match",
    "if-modified-since",
    "if-none-match",
    "if-range",
    "if-unmodified-since",
    "origin",
    "range",
    "x-amz-acl",
    "x-amz-checksum-algorithm",
    "x-amz-checksum-crc32",
    "x-amz-checksum-crc64nvme",
    "x-amz-checksum-mode",
    "x-amz-checksum-sha256",
    "x-amz-checksum-type",
    "x-amz-copy-source",
    "x-amz-copy-source-if-match",
    "x-amz-copy-source-if-modified-since",
    "x-amz-copy-source-range",
    "x-amz-decoded-content-length",
    "x-amz-if-match-size",
    "x-amz-max-parts",
    "x-amz-meta-a",
    "x-amz-metadata-directive",
    "x-amz-mp-object-size",
    "x-amz-object-attributes",
    "x-amz-part-number-marker",
    "x-amz-storage-class",
    "x-amz-tagging",
    "x-amz-tagging-directive",
    "x-amz-trailer",
];
/// Values that some of them have.
const VALUES: [&str; 35] = [
    "*",
    "\"0cc175b9c0f1b6a831c399e269772661\"",
    "1",
    "100-continue",
    "1000",
    "2",
    "/bucket/a.b%2Fc",
    "/other/a",
    "other/a?versionId=null",
    "20130524T000000Z",
    "AAAAAA==",
    "AWS4-HMAC-SHA256",
    "COPY",
    "CRC32",
    "ENABLED",
    "ETag,ObjectParts,Checksum",
    "FULL_OBJECT",
    "GMT",
    "PUT",
    "REPLACE",
    "SHA256",
    "Sun, 06 Nov 1994 08:49:37 GMT",
    "aws-chunked",
    "a=1&b=2",
    "bucket",
    "bytes=0-0",
    "bytes=0-9,20-30",
    "bytes=-5",
    "bytes=18446744073709551615-",
    "https://a.test",
    "private",
    "url",
    "x-amz-checksum-crc32",
    "x-amz-checksum-sha256",
    "/",
];
const CONTENTS: [&str; 5] = [
    "UNSIGNED-PAYLOAD",
    "UNSIGNED-PAYLOAD",
    "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
];
const XML: [&str; 6] = [
    "<Delete><Quiet>true</Quiet><Object><Key>a</Key></Object><Object><Key>new</Key><ETag>x</ETag></Object></Delete>",
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"0cc175b9c0f1b6a831c399e269772661\"</ETag>\
     <ChecksumCRC32>AAAAAA==</ChecksumCRC32></Part></CompleteMultipartUpload>",
    "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>eu\
     </LocationConstraint></CreateBucketConfiguration>",
    "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>",
    "<CORSConfiguration><CORSRule><ID>a</ID><AllowedOrigin>https://*.test</AllowedOrigin><AllowedMethod>PUT\
     </AllowedMethod><AllowedHeader>*</AllowedHeader><ExposeHeader>etag</ExposeHeader><MaxAgeSeconds>5\
     </MaxAgeSeconds></CORSRule></CORSConfiguration>",
    "<LifecycleConfiguration><Rule><ID>a</ID><Status>Enabled</Status><Filter><And><Prefix>a</Prefix><Tag>\
     <Key>a</Key><Value>1</Value></Tag><ObjectSizeLessThan>5</ObjectSizeLessThan></And></Filter><Expiration>\
     <Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
];
const TAGS: [&str; 9] = [
    "<a>",
    "</a>",
    "<Part>",
    "</Delete>",
    "&#0;",
    "&amp;",
    "<!DOCTYPE a [<!ENTITY b \"c\">]>",
    "<![CDATA[",
    "<!--",
];

/// Returns a value for a parameter or a header.
fn value(random: &mut Random) -> String {
    match random.below(6) {
        0 => random.number().to_string(),
        1 => random.text(20),
        2 => {
            let value = random.one_of(&VALUES);
            random.damage_text(value, &VALUES)
        }
        3 => format!("bytes={}-{}", random.number(), random.number()),
        _ => random.one_of(&VALUES).to_owned(),
    }
}

/// Returns a body in chunks, of which some are wrong.
fn chunked(random: &mut Random) -> Vec<u8> {
    let mut body = Vec::new();
    for _ in 0..random.below(4) {
        let data = random.bytes(1..300);
        body.extend(format!("{:x};chunk-signature={}\r\n", data.len(), hex([7; 32])).into_bytes());
        body.extend(data);
        body.extend(b"\r\n");
    }
    body.extend(b"0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n");
    if random.once_in(2) {
        random.damage(&mut body);
    }
    body
}

fn now() -> String {
    let time = iso8601(SystemTime::now()).replace(['-', ':'], "");
    format!("{}Z", time.split('.').next().expect("it has milliseconds"))
}

/// Returns a request with a signature that is right, unless something is damaged after that.
fn request(random: &mut Random, upload: &str) -> Vec<u8> {
    let method = random.one_of(&METHODS);
    let mut path = random.one_of(&PATHS).to_owned();
    if random.once_in(8) {
        path = random.damage_text(&path, &["/", "..", "%2F", "%", "?", "\0"]);
    }
    let mut query = Vec::new();
    for _ in 0..random.below(4) {
        let name = random.one_of(&PARAMETERS);
        let is_real = name == "uploadId" && !random.once_in(4);
        query.push((name.to_owned(), if is_real { upload.to_owned() } else { value(random) }));
    }
    let body = match random.below(5) {
        0 => Vec::new(),
        1 => chunked(random),
        2 => {
            // Many elements in each other
            let xml = random.one_of(&XML);
            let deep = random.one_of(&["<a>", "<Object>", "<Part>"]).repeat(random.below(5000));
            format!("<Delete>{deep}{xml}").into_bytes()
        }
        3 => {
            let xml = random.one_of(&XML);
            random.damage_text(xml, &TAGS).into_bytes()
        }
        _ => random.one_of(&XML).into(),
    };
    let content =
        if random.once_in(4) { hex(Sha256::digest(&body)) } else { random.one_of(&CONTENTS).into() };
    let time = now();
    let mut headers = HeaderMap::new();
    headers.insert("host", HeaderValue::from_static("localhost"));
    headers.insert("x-amz-date", time.parse().expect("a value"));
    headers.insert("x-amz-content-sha256", content.parse().expect("a value"));
    if content.starts_with("STREAMING") && !random.once_in(8) {
        headers.insert("x-amz-decoded-content-length", random.below(600).into());
    }
    for _ in 0..random.below(5) {
        let name = HeaderName::from_static(HEADERS[random.below(HEADERS.len())]);
        if let Ok(value) = HeaderValue::from_bytes(value(random).as_bytes()) {
            headers.append(name, value);
        }
    }

    if method == "PUT" && random.once_in(3) {
        let source = random.one_of(&["/bucket/a", "/other/a", "other/a.b%2Fc", "/bucket/../other/a"]);
        headers.insert("x-amz-copy-source", source.parse().expect("a value"));
    }

    // As a client signs it, in a header or in the URL
    let mut names: Vec<_> = headers.keys().map(HeaderName::as_str).collect();
    names.sort_unstable();
    let credential = format!("key/{}/any/s3/aws4_request", &time[..8]);
    let is_presigned = random.once_in(4);
    if is_presigned {
        query.retain(|(name, _)| !name.starts_with("X-Amz-"));
        query.extend(
            [
                ("X-Amz-Algorithm", ALGORITHM),
                ("X-Amz-Credential", &credential),
                ("X-Amz-Date", &time),
                ("X-Amz-Expires", "60"),
                ("X-Amz-SignedHeaders", &names.join(";")),
            ]
            .map(|(name, value)| (name.to_owned(), value.to_owned())),
        );
    }
    let pairs: Vec<_> =
        query.iter().map(|(name, value)| format!("{}={}", encode_query(name), encode_query(value))).collect();
    let mut query = pairs.join("&");
    let parsed = Query::parse(&query).expect("it is encoded");
    let hash = hash_request(
        &Method::try_from(method).expect("a method"),
        &path,
        &parsed,
        &headers,
        &names,
        &content,
    );
    let signature = Signer::new(SECRET_KEY, &time, "any").sign(ALGORITHM, &hash);
    let mut head = String::new();
    if is_presigned {
        query += &format!("&X-Amz-Signature={signature}");
    } else {
        head = format!(
            "authorization: {ALGORITHM} Credential={credential},SignedHeaders={},Signature={signature}\r\n",
            names.join(";")
        );
    }
    let mut request = format!("{method} {}?{query} HTTP/1.1\r\nconnection: close\r\n", encode_path(&path));
    request += &format!("content-length: {}\r\n{head}", body.len());
    let mut request = request.into_bytes();
    for (name, value) in &headers {
        request.extend([name.as_str().as_bytes(), b": ", value.as_bytes(), b"\r\n"].concat());
    }
    request.extend(b"\r\n");
    request.extend(body);
    request
}

/// Whether a thread of a server has ended a connection with a panic.
static HAS_PANIC: AtomicBool = AtomicBool::new(false);

/// Sends bytes as they are, and returns the answer. `is_whole` is whether the server can
/// know where they end.
fn exchange(address: SocketAddr, request: &[u8], is_whole: bool) -> Vec<u8> {
    let mut stream = TcpStream::connect(address).expect("connects");
    stream.set_read_timeout(Some(Duration::from_secs(20))).expect("sets it");
    // The server may have enough before the end, and closes the connection
    if stream.write_all(request).is_ok() && !is_whole {
        let _ = stream.shutdown(Shutdown::Write);
    }
    let mut answer = Vec::new();
    if let Err(error) = stream.read_to_end(&mut answer) {
        let is_late = [std::io::ErrorKind::WouldBlock, std::io::ErrorKind::TimedOut].contains(&error.kind());
        assert!(!is_late, "there is no answer: {}", request.escape_ascii());
    }
    answer
}

#[compio::test]
async fn test_no_request_stops_the_server() {
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        let thread = std::thread::current();
        if thread.name().is_some_and(|name| name.starts_with("gateway-")) {
            HAS_PANIC.store(true, Ordering::Relaxed);
        }
        hook(panic);
    }));
    let (mut server, mut upload, mut count, mut answers) = (None, String::new(), 0, [0; 6]);
    run(MOST_BYTES, async |random: &mut Random| {
        // It keeps all objects in memory
        if count % 1000 == 0 {
            let store = MemoryStore::new();
            store.bucket_create("bucket").await.expect("creates it");
            let mut writer =
                store.object_writer("bucket", "a.b/c", WriterOptions::default()).await.expect("starts");
            writer.write(Bytes::from_static(b"0123456789")).await.expect("writes it");
            writer.close("0cc175b9c0f1b6a831c399e269772661".into(), None).await.expect("writes it");
            let id = store.upload_create("bucket", "parts", WriterOptions::default()).await.expect("starts");
            let of = Upload { bucket: "bucket".into(), name: "parts".into(), id: id.clone() };
            let mut part = store.upload_writer(&of, 1).await.expect("starts");
            part.write(Bytes::from_static(b"a")).await.expect("writes it");
            part.close("0cc175b9c0f1b6a831c399e269772661".into(), None).await.expect("writes it");
            upload = id;
            let key = AccessKey::new("key", SECRET_KEY);
            let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![key]);
            options.threads = NonZeroUsize::new(1);
            options.domain = Some("s3.test".into());
            let started = Server::start(options, async move || Ok(store.clone())).await;
            server = Some(started.expect("starts"));
        }
        count += 1;
        let mut request = request(random, &upload);
        let is_whole = !random.once_in(8);
        if !is_whole {
            random.damage(&mut request);
        }
        let address = server.as_ref().expect("it was started").address();
        let answer = exchange(address, &request, is_whole);
        assert!(!HAS_PANIC.load(Ordering::Relaxed), "a panic: {}", request.escape_ascii());
        if let Some(status) = answer.get(9..12) {
            answers[usize::from(status[0] - b'0').min(5)] += 1;
        } else {
            assert!(!is_whole, "no answer: {}", request.escape_ascii());
        }
    })
    .await;
    eprintln!("answers by the first digit of their status: {answers:?}");
    assert!(answers[2] > 0 && answers[4] > 0, "most requests are understood: {answers:?}");
}

#[compio::test]
async fn test_no_text_stops_who_parses_it() {
    let keys = Keys::new(vec![AccessKey::new("key", SECRET_KEY)]);
    run(MOST_BYTES, async |random: &mut Random| {
        let text = value(random);
        let _ = encoding::unhex::<32>(&text);
        let _ = encoding::parse_basic(&random.damage_text("20130524T000000Z", &["9999", "0229", "é"]));
        if let Some(range) = object_read::parse_range(&text) {
            let size = random.number();
            assert!(range.resolve(size).is_none_or(|range| range.start < range.end && range.end <= size));
        }
        let path = random.damage_text("/bucket/a%2Fb", &["%", "%ff", "//", "?"]);
        if let Some(path) = encoding::decode_path(&path) {
            let host = random.damage_text("bucket.s3.test:80", &["s3.test", ".", ":"]);
            let _ = Address::find(&host, &path, Some("s3.test"));
            assert_eq!(encoding::decode_path(&encode_path(&path)), Some(path));
        }

        // Headers and queries, also those with a signature
        let mut headers = HeaderMap::new();
        for name in HEADERS {
            if random.once_in(4)
                && let Ok(value) = HeaderValue::from_bytes(value(random).as_bytes())
            {
                headers.append(name, value);
            }
        }
        let time = now();
        let signature = hex([7; 32]);
        let authorization = format!(
            "{ALGORITHM} Credential=key/{}/any/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={signature}",
            &time[..8]
        );
        let authorization = random.damage_text(&authorization, &[",", "=", ";", "/", "Signature="]);
        if let Ok(value) = HeaderValue::from_bytes(authorization.as_bytes()) {
            headers.insert("authorization", value);
            headers.insert("x-amz-date", time.parse().expect("a value"));
        }
        let query = format!("X-Amz-Signature=a&X-Amz-Date={time}&X-Amz-Meta-b=c&X-Amz-Expires=60&prefix=%2F");
        if let Some(mut query) = Query::parse(&random.damage_text(&query, &["&", "=", "%", "X-Amz-", "+"])) {
            let _ = keys.check(&Method::GET, &path, &query, &headers, SystemTime::now());
            let _ = auth::take_headers(&mut query, &mut headers);
        }
        let _ = Checksum::find(&headers);
        let _ = object_write::writer_options(&headers);
        let _ = object_write::write_condition(&headers);
        let _ = object_read::range_header(&headers);
        let object = Object {
            size: random.number(),
            etag: "a".into(),
            checksum: None,
            modified: UNIX_EPOCH + Duration::from_millis(random.number().min(253_402_300_799_999)),
            headers: Default::default(),
            metadata: Default::default(),
            tags: Default::default(),
            parts: Vec::new(),
        };
        let _ = object_read::check_conditions(&headers, "", &object);
        let _ = object_read::allows_range(&headers, &object);
        // Of all times that an object can have
        let _ = (iso8601(object.modified), object_read::http_date(object.modified));
    })
    .await;
}

#[compio::test]
async fn test_a_body_in_chunks_is_the_same_whatever_its_pieces() {
    run(MOST_BYTES, async |random: &mut Random| {
        let body = chunked(random);
        let (is_signed, may_have_trailers) = (random.once_in(4), random.once_in(2));
        let mut decode = |most: usize| {
            let signer = Signer::new(SECRET_KEY, "20130524T000000Z", "any");
            let signer = is_signed.then(|| ChunkSigner::new(signer, "a"));
            let mut chunks = Chunks::new(signer, may_have_trailers);
            let (mut data, mut at) = (Vec::new(), 0);
            while at < body.len() {
                let end = body.len().min(at + 1 + random.below(most));
                chunks.feed(Bytes::copy_from_slice(&body[at..end]));
                at = end;
                loop {
                    match chunks.next() {
                        Ok(Some(piece)) => data.extend_from_slice(&piece),
                        Ok(None) => break,
                        Err(error) => return Err(error.code),
                    }
                }
            }
            Ok((data, chunks.is_complete()))
        };
        assert_eq!(decode(1 << 20), decode(9), "{}", body.escape_ascii());
    })
    .await;
}

/// What nobody without the right to use the other bucket may see.
const HIDDEN: &str = "nobody-may-see-this";

/// Makes a bucket that a key may use and another one, and returns the uploads in them.
async fn two_buckets(store: &MemoryStore) -> [String; 2] {
    let mut uploads = Vec::new();
    for bucket in ["bucket", "other"] {
        store.bucket_create(bucket).await.expect("creates it");
        for name in ["a", "a.b/c", if bucket == "other" { HIDDEN } else { "b" }] {
            let options = WriterOptions::default();
            let mut writer = store.object_writer(bucket, name, options.clone()).await.expect("starts");
            let data = if bucket == "other" { HIDDEN } else { "0123456789" };
            writer.write(Bytes::from_static(data.as_bytes())).await.expect("writes it");
            writer.close("0cc175b9c0f1b6a831c399e269772661".into(), None).await.expect("writes it");
        }
        let id = store.upload_create(bucket, "parts", WriterOptions::default()).await.expect("starts");
        let of = Upload { bucket: bucket.into(), name: "parts".into(), id: id.clone() };
        let mut part = store.upload_writer(&of, 1).await.expect("starts");
        part.write(Bytes::from_static(b"a")).await.expect("writes it");
        part.close("0cc175b9c0f1b6a831c399e269772661".into(), None).await.expect("writes it");
        uploads.push(id);
    }
    uploads.try_into().expect("two")
}

/// Returns all that there is in the other bucket, and which buckets there are beside the first.
async fn others(store: &MemoryStore) -> String {
    let buckets: Vec<_> = store.bucket_list().await.expect("lists them").into_iter().collect();
    let objects = store.object_list("other", "", None, None, 100).await;
    let uploads = store.upload_list("other", "", None, 100).await.expect("lists them");
    let mut parts = Vec::new();
    for upload in &uploads.uploads {
        let of = Upload { bucket: "other".into(), name: upload.name.clone(), id: upload.id.clone() };
        parts.push(store.part_list(&of, 0, 100).await.expect("lists them"));
    }
    let buckets: Vec<_> = buckets.into_iter().filter(|bucket| bucket.name != "bucket").collect();
    format!("{buckets:?} {objects:?} {uploads:?} {parts:?}")
}

#[compio::test]
async fn test_no_request_goes_beyond_the_rights_of_its_key() {
    let (mut started, mut count, mut fine) = (None, 0, [0; 2]);
    run(MOST_BYTES, async |random: &mut Random| {
        if count % 200 == 0 {
            let read_only = count % 400 == 0;
            let store = MemoryStore::new();
            let uploads = two_buckets(&store).await;
            let buckets = (!read_only).then(|| vec!["bucket".to_owned(), "none-*".to_owned()]);
            let key = AccessKey { read_only, buckets, ..AccessKey::new("key", SECRET_KEY) };
            let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![key]);
            options.threads = NonZeroUsize::new(1);
            options.domain = Some("s3.test".into());
            let open = store.clone();
            let server = Server::start(options, async move || Ok(open.clone())).await.expect("starts");
            let before = if read_only { format!("{store:?}") } else { others(&store).await };
            let hidden = format!("{store:?}").matches(HIDDEN).count();
            started = Some((server, store, uploads, read_only, before, hidden));
        }
        count += 1;
        let (server, store, uploads, read_only, before, hidden) = started.as_ref().expect("it was started");
        let upload = &uploads[random.below(2)];
        let request = request(random, upload);
        let answer = exchange(server.address(), &request, true);
        let shown = || format!("{}\n{}", request.escape_ascii(), answer.escape_ascii());
        let now = if *read_only { format!("{store:?}") } else { others(store).await };
        assert!(now == *before, "it has changed something: {}", shown());
        if !read_only {
            // Nor may it get a copy, which it could read later
            let copies = format!("{store:?}").matches(HIDDEN).count();
            assert_eq!(copies, *hidden, "it has copied something: {}", shown());
            let text = String::from_utf8_lossy(&answer);
            let is_seen = text.contains(HIDDEN) || text.contains("<Name>other<");
            assert!(!is_seen, "it sees something: {}", shown());
        }
        fine[usize::from(*read_only)] += u32::from(answer.get(9) == Some(&b'2'));
    })
    .await;
    eprintln!("requests that were fine, by a key for one bucket and by one that can only read: {fine:?}");
    assert!(fine[0] > 0, "{fine:?}");
}

#[compio::test]
async fn test_no_certificate_and_no_handshake_stops_the_server() {
    let made = rcgen::generate_simple_self_signed(["s3.test".to_owned()]).expect("makes it");
    let good = ServerCertificate {
        certificate: made.cert.pem().into(),
        key: made.signing_key.serialize_pem().into(),
    };
    let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![AccessKey::new("key", SECRET_KEY)]);
    options.threads = NonZeroUsize::new(1);
    options.certificate = Some(good.clone());
    let store = MemoryStore::new();
    let server = Server::start(options, async move || Ok(store.clone())).await.expect("starts");
    run(MOST_BYTES, async |random: &mut Random| {
        let mut wrong = good.clone();
        let is_key = random.once_in(2);
        random.damage(if is_key { &mut wrong.key } else { &mut wrong.certificate });
        // Whether it can be read or not
        let _ = server.set_certificate(&wrong);

        // The start of a handshake, or what looks like it
        let hello = random.bytes(0..600);
        let length = if random.once_in(4) { random.number() as u16 } else { hello.len() as u16 + 4 };
        let inner = (hello.len() as u32).to_be_bytes();
        let start = [&[22, 3, 1][..], &length.to_be_bytes(), &[1], &inner[1..], &hello].concat();
        let answer = exchange(server.address(), &start, false);
        assert!(!answer.starts_with(b"HTTP"), "it speaks without TLS: {}", answer.escape_ascii());
    })
    .await;
    // It still knows the good one, and answers nobody without TLS
    server.set_certificate(&good).expect("it is right");
    let answer = exchange(server.address(), b"GET /-/healthy HTTP/1.1\r\nHost: a\r\n\r\n", false);
    assert!(!answer.starts_with(b"HTTP"), "{}", answer.escape_ascii());
}
