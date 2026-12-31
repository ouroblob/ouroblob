//! Servers that lie, are slow, or send without an end.

use std::cell::RefCell;
use std::net::Ipv4Addr;
use std::net::SocketAddr;

use compio::io::AsyncRead;
use compio::io::AsyncWriteExt;
use compio::net::TcpListener;
use compio::runtime::spawn;
use compio::time::timeout;
use futures_util::future::join_all;

use super::*;

type Asked = Rc<RefCell<Vec<String>>>;

/// Answers each request with these pieces, each after a while, and closes the connection.
async fn serve(answer: impl Fn(&str, usize) -> Vec<(u64, String)> + 'static) -> (SocketAddr, Asked) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("listens");
    let address = listener.local_addr().expect("has one");
    let (asked, answer) = (Asked::default(), Rc::new(answer));
    let heads = asked.clone();
    spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (heads, answer) = (heads.clone(), answer.clone());
            spawn(async move {
                let mut input = Vec::new();
                while !input.windows(4).any(|end| end == b"\r\n\r\n") {
                    let (read, data) = stream.read(Vec::with_capacity(4096)).await.into();
                    if read.unwrap_or(0) == 0 {
                        return;
                    }
                    input.extend_from_slice(&data);
                }
                let head = String::from_utf8_lossy(&input).into_owned();
                heads.borrow_mut().push(head.clone());
                let count = heads.borrow().len();
                for (after, piece) in answer(&head, count) {
                    sleep(Duration::from_millis(after)).await;
                    if stream.write_all(piece.into_bytes()).await.0.is_err() {
                        return;
                    }
                }
            })
            .detach();
        }
    })
    .detach();
    (address, asked)
}

fn whole(status: &str, headers: &str, body: &str) -> Vec<(u64, String)> {
    let length = body.len();
    vec![(
        0,
        format!("HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {length}\r\n{headers}\r\n{body}"),
    )]
}

async fn client(address: SocketAddr, change: impl FnOnce(&mut BucketOptions)) -> Bucket {
    let mut options = BucketOptions::new(format!("http://{address}"), "bucket", "key", "verysecret");
    options.patience = Duration::from_millis(300);
    options.attempts = 2;
    change(&mut options);
    Bucket::new(options).await.expect("they are right")
}

#[compio::test]
async fn test_an_object_is_finished_only_if_the_server_says_so() {
    for body in ["", "<html>Please log in</html>", "\n\n   "] {
        let (address, _) = serve(move |head, _| match () {
            () if head.contains("?uploads") => whole("200 OK", "", "<R><UploadId>1</UploadId></R>"),
            () if head.starts_with("PUT") => whole("200 OK", "etag: \"a\"\r\n", ""),
            () if head.starts_with("POST") => whole("200 OK", "", body),
            () => whole("404 Not Found", "", ""),
        })
        .await;
        let bucket = client(address, |_| {}).await;
        let mut upload = bucket.upload("a").await.expect("starts");
        upload.write("0123".into()).await.expect("writes");
        let done = upload.finish().await;
        assert!(done.is_err(), "{body:?}: {done:?}");
    }
}

#[compio::test]
async fn test_a_server_that_takes_long_to_put_parts_together_is_waited_for() {
    let (address, asked) = serve(move |head, _| match () {
        () if head.contains("?uploads") => whole("200 OK", "", "<R><UploadId>1</UploadId></R>"),
        () if head.starts_with("PUT") => whole("200 OK", "etag: \"a\"\r\n", ""),
        () if head.starts_with("POST") => {
            // As AWS does: spaces every few seconds, until it is done
            let mut pieces = vec![(0, "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n".to_owned())];
            pieces.extend((0..10).map(|_| (100, " ".to_owned())));
            pieces.push((0, "<CompleteMultipartUploadResult/>".to_owned()));
            pieces
        }
        () => whole("404 Not Found", "", ""),
    })
    .await;
    let bucket = client(address, |_| {}).await;
    let mut upload = bucket.upload("a").await.expect("starts");
    upload.write("0123".into()).await.expect("writes");
    let done = upload.finish().await;
    let posts =
        asked.borrow().iter().filter(|head| head.starts_with("POST") && head.contains("uploadId")).count();
    assert_eq!((done, posts), (Ok(4), 1));
}

#[compio::test]
async fn test_a_list_of_uploads_without_an_end_ends() {
    let (address, asked) = serve(|_, count| {
        let marker = count % 2;
        let upload = "<Upload><Key>a</Key><UploadId>1</UploadId><Initiated>2013-05-24T00:00:00.000Z</Initiated></Upload>";
        let body = format!("<L><IsTruncated>true</IsTruncated>{upload}<NextKeyMarker>a{marker}</NextKeyMarker></L>");
        whole("200 OK", "", &body)
    })
    .await;
    let bucket = client(address, |_| {}).await;
    let done = timeout(Duration::from_secs(2), bucket.uploads("a")).await;
    assert!(done.is_ok(), "it still asks after {} requests", asked.borrow().len());
}

#[compio::test]
async fn test_a_list_has_only_what_was_asked_for() {
    for keys in [&["other/1"][..], &["a/2", "a/1"], &["a/1", "a/1"], &["a/0"]] {
        let (address, _) = serve(|_, _| {
            let object = |key: &&str| {
                format!("<Contents><Key>{key}</Key><Size>1</Size><LastModified>2013-05-24T00:00:00Z</LastModified></Contents>")
            };
            let objects: String = keys.iter().map(object).collect();
            whole("200 OK", "", &format!("<L><IsTruncated>false</IsTruncated>{objects}</L>"))
        })
        .await;
        let list = client(address, |_| {}).await.list("a/", "a/0").await;
        assert!(list.is_err(), "{keys:?}: {list:?}");
    }
}

#[compio::test]
async fn test_uploads_have_only_what_was_asked_for() {
    let (address, _) = serve(|_, _| {
        let upload = "<Upload><Key>other/1</Key><UploadId>1</UploadId><Initiated>2013-05-24T00:00:00.000Z</Initiated></Upload>";
        whole("200 OK", "", &format!("<L><IsTruncated>false</IsTruncated>{upload}</L>"))
    })
    .await;
    let uploads = client(address, |_| {}).await.uploads("a/").await;
    assert!(uploads.is_err(), "{uploads:?}");
}

#[compio::test]
async fn test_an_error_is_short_and_one_line() {
    let long = "x\n".repeat(1 << 20);
    let (address, _) = serve(move |_, _| {
        whole("403 Forbidden", "", &format!("<Error><Code>Denied</Code><Message>{long}</Message></Error>"))
    })
    .await;
    let error = client(address, |_| {}).await.read("a", 0..1).await.expect_err("refused").to_string();
    assert!(error.contains("Denied") && error.len() < 2000 && !error.contains('\n'), "{} bytes", error.len());
}

#[compio::test]
async fn test_no_key_is_in_an_error() {
    let options = BucketOptions::new("https://me:verysecret@s3.test", "bucket", "key", "secret");
    let error = Bucket::new(options).await.expect_err("no key can be there").to_string();
    assert!(!error.contains("verysecret"), "{error}");
}

#[compio::test]
async fn test_a_bucket_that_is_gone_is_not_an_object_that_is_gone() {
    let (address, _) = serve(|_, _| whole("404 Not Found", "", "<html>no such site</html>")).await;
    let bucket = client(address, |_| {}).await;
    // Nobody can tell from the answer to HEAD, which has no body
    let found = (bucket.delete("a").await, bucket.read("a", 0..1).await);
    assert!(matches!(found, (Err(Error::Unavailable(_)), Err(Error::Unavailable(_)))), "{found:?}");
}

#[compio::test]
async fn test_a_redirect_is_not_followed() {
    let (other, reached) = serve(|_, _| whole("200 OK", "", "")).await;
    let (address, _) =
        serve(move |_, _| whole("307 Temporary Redirect", &format!("location: http://{other}/\r\n"), ""))
            .await;
    let bucket = client(address, |_| {}).await;
    let error = bucket.write("a", "0".into()).await.expect_err("it is elsewhere");
    assert!(matches!(error, Error::Refused { status: 307, .. }), "{error}");
    assert_eq!(reached.borrow().len(), 0);
}

/// Sends a byte every few milliseconds, which is progress each time.
#[compio::test]
async fn test_a_slow_answer_ends() {
    let (address, _) = serve(|_, _| {
        let mut pieces = vec![(
            0,
            "HTTP/1.1 206 Any\r\ncontent-range: bytes 0-999/1000\r\ncontent-length: 1000\r\n\r\n".to_owned(),
        )];
        pieces.extend((0..1000).map(|_| (20, "a".to_owned())));
        pieces
    })
    .await;
    let start = Instant::now();
    let error = client(address, |_| {}).await.read("a", 0..1000).await.expect_err("too slow");
    assert!(start.elapsed() < Duration::from_secs(2), "{:?} {error}", start.elapsed());
}

#[compio::test]
async fn test_a_slow_head_ends() {
    let (address, _) = serve(|_, _| {
        let mut pieces = vec![(0, "HTTP/1.1 200 OK\r\n".to_owned())];
        pieces.extend((0..1000).map(|at| (20, format!("a{at}: b\r\n"))));
        pieces
    })
    .await;
    let start = Instant::now();
    _ = client(address, |_| {}).await.read("a", 0..1000).await.expect_err("too slow");
    assert!(start.elapsed() < Duration::from_secs(2));
}

/// Many wait for a server that is away: how long does the last one?
#[compio::test]
async fn test_who_waits_for_a_connection_does_not_wait_for_all_before_it() {
    let (address, _) = serve(|_, _| vec![(60_000, String::new())]).await;
    let bucket = client(address, |options| options.connections = 2).await;
    let reads = (0..12).map(async |_| {
        let start = Instant::now();
        _ = bucket.read("a", 0..1).await.expect_err("it is away");
        start.elapsed()
    });
    let took = join_all(reads).await;
    let (first, last) = (took.iter().min().expect("some"), took.iter().max().expect("some"));
    assert!(*last < 2 * *first, "the first {first:?}, the last {last:?}");
}

/// A server with that certificate, which answers all with 200.
async fn serve_tls(names: &[&str]) -> (SocketAddr, String) {
    let names: Vec<_> = names.iter().map(|name| (*name).to_owned()).collect();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(names).expect("makes it");
    let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(signing_key.serialize_pem().as_bytes())
        .expect("a key");
    #[allow(deprecated, reason = "as in the code")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("fine")
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .expect("fine");
    let acceptor = futures_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("listens");
    let address = listener.local_addr().expect("has one");
    spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let acceptor = acceptor.clone();
            spawn(async move {
                use futures_util::AsyncReadExt;
                use futures_util::AsyncWriteExt;
                let stream = Box::pin(compio::io::compat::AsyncStream::with_capacity(4096, stream));
                let Ok(mut stream) = acceptor.accept(stream).await else { return };
                _ = stream.read(&mut [0; 4096]).await;
                _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n").await;
                _ = stream.flush().await;
                pending_forever().await;
            })
            .detach();
        }
    })
    .detach();
    (address, cert.pem())
}

async fn pending_forever() {
    futures_util::future::pending::<()>().await;
}

#[compio::test]
async fn test_only_the_right_certificate_is_trusted() {
    let (address, ca) = serve_tls(&["localhost"]).await;
    let (_, other) = serve_tls(&["localhost"]).await;
    let ask = async |host: &str, ca: &str| {
        let endpoint = format!("https://{host}:{}", address.port());
        let mut options = BucketOptions::new(endpoint, "bucket", "key", "secret");
        options.ca = Some(ca.as_bytes().to_vec());
        options.attempts = 1;
        Bucket::new(options).await.expect("they are right").length("a").await
    };
    assert_eq!(ask("localhost", &ca).await, Ok(Some(5)));
    // Signed by somebody else, and for another name
    for (host, ca) in [("localhost", &other), ("127.0.0.1", &ca)] {
        let error = ask(host, ca).await.expect_err("it is another server").to_string();
        assert!(error.contains("certificate"), "{error}");
    }
}

/// Each of these could be taken for the bytes 10 to 19 of an object that has 100.
#[compio::test]
async fn test_only_the_range_that_was_asked_for_is_an_answer() {
    let body = |length: usize| "0123456789abcdefghij"[..length].to_owned();
    for (status, range, length) in [
        // Another place
        (206, "bytes 0-9/100", 10),
        (206, "bytes 11-20/100", 10),
        // Fewer or more bytes than the header says
        (206, "bytes 10-19/100", 9),
        (206, "bytes 10-19/100", 11),
        // It is cut off, and the object goes on
        (206, "bytes 10-14/100", 5),
        (206, "bytes 10-14/*", 5),
        // All of the object, or nobody knows what
        (200, "bytes 10-19/100", 10),
        (206, "", 10),
    ] {
        let (address, asked) = serve(move |_, _| {
            let header = if range.is_empty() { String::new() } else { format!("content-range: {range}\r\n") };
            whole(&format!("{status} Any"), &header, &body(length))
        })
        .await;
        let read = client(address, |_| {}).await.read("a", 10..20).await;
        assert!(matches!(read, Err(Error::Unavailable(_))), "{status} {range} {length}: {read:?}");
        assert_eq!(asked.borrow().len(), 2, "it may be better the next time");
    }
    // It ends before the range does
    let (address, _) =
        serve(move |_, _| whole("206 Any", "content-range: bytes 10-14/15\r\n", "01234")).await;
    assert_eq!(client(address, |_| {}).await.read("a", 10..20).await, Ok("01234".into()));
}

#[compio::test]
async fn test_an_answer_without_an_end_takes_no_memory() {
    let sent = Rc::new(Cell::new(0));
    let count = sent.clone();
    let (address, _) = serve(move |_, _| {
        count.set(count.get() + 1);
        // Without a length
        let mut pieces = vec![(0, "HTTP/1.1 206 Any\r\ncontent-range: bytes 0-9/10\r\n\r\n".to_owned())];
        pieces.extend((0..1000).map(|_| (1, "a".repeat(1000))));
        pieces
    })
    .await;
    let start = Instant::now();
    let error = client(address, |options| options.patience = Duration::from_secs(9)).await;
    let error = error.read("a", 0..10).await.expect_err("it is too much");
    assert!(error.to_string().contains("more than"), "{error}");
    // Each attempt ends with the first piece that is too much, and not with the last one
    assert!(start.elapsed() < Duration::from_millis(900), "{:?}", start.elapsed());
    assert_eq!(sent.get(), 2);
}

/// With a large body, the limit for all of the request is much longer than that for a server
/// that does nothing.
#[compio::test]
async fn test_a_server_that_does_nothing_is_not_waited_for_as_long_as_for_a_large_body() {
    let (address, _) = serve(|_, _| vec![(60_000, String::new())]).await;
    let bucket = client(address, |options| options.attempts = 1).await;
    let start = Instant::now();
    _ = bucket.write("a", vec![0; 40 << 20].into()).await.expect_err("it says nothing");
    assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
}

#[compio::test]
async fn test_the_pause_between_attempts_gets_longer() {
    let times = Rc::new(RefCell::new(Vec::new()));
    let noted = times.clone();
    let (address, _) = serve(move |_, _| {
        noted.borrow_mut().push(Instant::now());
        whole("503 Slow Down", "", "<Error><Code>SlowDown</Code></Error>")
    })
    .await;
    let bucket = client(address, |options| options.attempts = 5).await;
    _ = bucket.read("a", 0..1).await.expect_err("it is busy");
    let times = times.borrow();
    let pauses: Vec<_> = times.windows(2).map(|pair| pair[1] - pair[0]).collect();
    // Each is between half and one and a half of twice the one before
    assert_eq!(pauses.len(), 4);
    assert!(pauses[2] + pauses[3] > 2 * (pauses[0] + pauses[1]), "{pauses:?}");
}
