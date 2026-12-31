use std::cell::Cell;
use std::net::Ipv4Addr;

use ouroblob_test_bucket::Asked;
use ouroblob_test_bucket::Fault;
use ouroblob_test_bucket::TestBucket;

use compio::time::timeout;

use super::*;

/// How long the server may do nothing in these tests.
const PATIENCE: Duration = Duration::from_millis(300);

async fn start() -> (TestBucket, Bucket) {
    start_with(|_| {}).await
}

async fn start_with(change: impl FnOnce(&mut BucketOptions)) -> (TestBucket, Bucket) {
    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    let mut options = BucketOptions::new(format!("http://{}", server.address()), "bucket", "key", "secret");
    options.patience = PATIENCE;
    change(&mut options);
    (server, Bucket::new(options).await.expect("they are right"))
}

/// Something goes wrong with the first so many requests.
fn first(count: u32, fault: Fault) -> impl FnMut(&Asked) -> Fault {
    let mut left = count;
    move |_| match left.checked_sub(1) {
        Some(less) => {
            left = less;
            fault
        }
        None => Fault::None,
    }
}

#[compio::test]
async fn test_objects_are_written_read_and_deleted() {
    let (server, bucket) = start().await;
    let name = "a/b c+é";
    bucket.write(name, Bytes::from_static(b"0123456789")).await.expect("writes");
    assert_eq!(server.names(), [name]);
    assert_eq!(bucket.length(name).await, Ok(Some(10)));
    for (range, data) in [(0..10, "0123456789"), (3..5, "34"), (9..10, "9"), (2..2, ""), (8..20, "89")] {
        assert_eq!(bucket.read(name, range).await.expect("reads"), data);
    }
    assert_eq!(bucket.read(name, 10..12).await.expect("it ends before"), "");
    bucket.delete(name).await.expect("deletes");
    bucket.delete(name).await.expect("it is gone already");
    assert_eq!(bucket.length(name).await, Ok(None));
    assert_eq!(bucket.read(name, 0..1).await, Err(Error::NotFound(name.to_owned())));
}

#[compio::test]
async fn test_requests_are_sent_again_if_they_fail() {
    let faults = [
        Fault::Refuse(500, "InternalError"),
        Fault::Refuse(503, "SlowDown"),
        Fault::Refuse(429, "TooManyRequests"),
        Fault::Refuse(400, "RequestTimeout"),
        Fault::Refuse(502, ""),
        Fault::Drop,
        Fault::Lose,
        Fault::Late(2 * PATIENCE),
        Fault::Silent,
        Fault::Cut,
    ];
    let (server, bucket) = start().await;
    for fault in faults {
        server.fail(first(2, fault));
        bucket.write("a", Bytes::from_static(b"0123")).await.expect("writes");
        assert_eq!(server.get("a").expect("it is there"), "0123", "{fault:?}");
        server.fail(first(2, fault));
        assert_eq!(bucket.read("a", 1..3).await.expect("reads"), "12", "{fault:?}");
        // The answer to this has no code, so a status of 400 can mean anything
        if !matches!(fault, Fault::Refuse(400, _)) {
            server.fail(first(2, fault));
            assert_eq!(bucket.length("a").await, Ok(Some(4)), "{fault:?}");
        }
        server.fail(first(2, fault));
        bucket.delete("a").await.expect("deletes");
        assert_eq!(server.get("a"), None, "{fault:?}");
    }
}

#[compio::test]
async fn test_it_gives_up_after_a_while() {
    let (server, bucket) = start_with(|options| options.attempts = 3).await;
    server.fail(|_| Fault::Refuse(503, "SlowDown"));
    let error = bucket.write("a", Bytes::new()).await.expect_err("the server fails");
    assert!(matches!(&error, Error::Unavailable(reason) if reason.contains("SlowDown")), "{error}");
    assert_eq!(server.take_asked().len(), 3);
}

#[compio::test]
async fn test_a_refusal_is_final() {
    let (server, bucket) = start().await;
    for (status, code) in
        [(403, "AccessDenied"), (404, "NoSuchBucket"), (301, "PermanentRedirect"), (400, "")]
    {
        server.fail(move |_| Fault::Refuse(status, code));
        let error = bucket.read("a", 0..1).await.expect_err("it is refused");
        assert!(matches!(&error, Error::Refused { status: found, .. } if *found == status), "{error}");
        assert_eq!(server.take_asked().len(), 1);
    }
}

#[compio::test]
async fn test_what_is_not_there_for_a_while_is_read() {
    let (server, bucket) = start().await;
    server.set("a", Some("0123".into()));
    server.fail(first(3, Fault::Refuse(404, "NoSuchKey")));
    assert_eq!(bucket.read("a", 0..4).await.expect("it is there now"), "0123");
    // Whoever only asks whether it is there hears that at once
    server.take_asked();
    assert_eq!(bucket.length("b").await, Ok(None));
    assert_eq!(server.take_asked().len(), 1);
}

#[compio::test]
async fn test_an_answer_that_comes_twice_is_not_that_of_the_next_request() {
    let (server, bucket) = start().await;
    server.set("a", Some("aaaa".into()));
    server.set("b", Some("bbbb".into()));
    server.fail(|_| Fault::Twice);
    for _ in 0..20 {
        assert_eq!(bucket.read("a", 0..4).await.expect("reads"), "aaaa");
        assert_eq!(bucket.read("b", 0..4).await.expect("reads"), "bbbb");
    }
}

#[compio::test]
async fn test_there_are_no_more_requests_at_once_than_allowed() {
    let (server, bucket) = start_with(|options| options.connections = 3).await;
    server.set("a", Some("0123".into()));
    server.fail(|_| Fault::Late(Duration::from_millis(5)));
    let reads = (0..30).map(|_| async { bucket.read("a", 0..4).await.expect("reads") });
    // Some of those that wait are dropped
    let dropped = (0..30).map(|_| async { _ = timeout(Duration::from_millis(12), bucket.length("a")).await });
    let both = futures_util::future::join(
        futures_util::future::join_all(reads),
        futures_util::future::join_all(dropped),
    );
    both.await;
    assert_eq!(server.most_at_once(), 3);
}

#[compio::test]
async fn test_a_large_object_at_once() {
    // The server is on the same thread, and says nothing while it makes the checksum of all of it
    let (server, bucket) = start_with(|options| options.patience = Duration::from_secs(20)).await;
    let data: Bytes = (0..20 << 20).map(|index: u32| index as u8).collect::<Vec<_>>().into();
    bucket.write("a", data.clone()).await.expect("writes");
    assert_eq!(server.get("a"), Some(data.clone()));
    assert_eq!(bucket.read("a", 0..data.len() as u64).await.expect("reads"), data);
}

#[compio::test]
async fn test_wrong_options() {
    let wrong = |change: fn(&mut BucketOptions)| async move {
        let mut options = BucketOptions::new("http://localhost", "bucket", "key", "secret");
        change(&mut options);
        assert!(matches!(Bucket::new(options.clone()).await, Err(Error::Options(_))), "{options:?}");
    };
    for endpoint in
        ["", "localhost:9000", "ftp://localhost", "http://a/b", "http://a@b", "http://", "http://é"]
    {
        let mut options = BucketOptions::new(endpoint, "bucket", "key", "secret");
        options.region.clear();
        assert!(matches!(Bucket::new(options).await, Err(Error::Options(_))), "{endpoint}");
    }
    wrong(|options| options.bucket.clear()).await;
    wrong(|options| options.bucket = "a/b".to_owned()).await;
    wrong(|options| options.connections = 0).await;
    wrong(|options| options.attempts = 0).await;
    wrong(|options| {
        options.endpoint = "https://localhost".to_owned();
        options.ca = Some(b"a".to_vec());
    })
    .await;
    let options = BucketOptions::new("http://localhost", "bucket", "key", "hidden");
    assert!(!format!("{options:?}").contains("hidden"));
    // A key that no header can have
    let (_server, bucket) = start_with(|options| options.key = SharedKey::new("a\nb", "secret")).await;
    assert!(matches!(bucket.length("a").await, Err(Error::Options(_))));
}

#[compio::test]
async fn test_nobody_waits_for_a_server_that_is_silent_for_long() {
    let (server, bucket) = start_with(|options| options.within = Duration::from_secs(60)).await;
    server.set("a", Some("0123".into()));
    server.fail(|_| Fault::Silent);
    let start = Instant::now();
    _ = bucket.read("a", 0..4).await.expect_err("it is silent");
    assert!(start.elapsed() < 5 * PATIENCE);
    // All others fail at once, and don't even ask
    server.take_asked();
    let start = Instant::now();
    for _ in 0..100 {
        _ = bucket.read("a", 0..4).await.expect_err("it is silent");
    }
    assert!(start.elapsed() < PATIENCE / 2);
    assert!(server.take_asked().is_empty());
    // One finds out that it is back
    server.fail(|_| Fault::None);
    sleep(2 * PATIENCE).await;
    for _ in 0..10 {
        assert_eq!(bucket.read("a", 0..4).await.expect("it is back"), "0123");
    }
}

#[compio::test]
async fn test_a_request_takes_no_longer_than_it_may() {
    let (server, bucket) = start_with(|options| options.within = PATIENCE).await;
    server.fail(|_| Fault::Refuse(503, "SlowDown"));
    let start = Instant::now();
    let error = bucket.read("a", 0..4).await.expect_err("it is busy");
    assert!(start.elapsed() < 2 * PATIENCE);
    assert!(error.to_string().contains("SlowDown"), "{error}");
}

#[compio::test]
async fn test_an_endpoint_is_always_written_in_the_same_way() {
    for (written, expected) in [
        ("https://S3.test/", "https://s3.test"),
        ("https://s3.test:443", "https://s3.test"),
        ("http://s3.test:443", "http://s3.test:443"),
        ("http://[::1]:80", "http://[::1]"),
    ] {
        let bucket = Bucket::new(BucketOptions::new(written, "bucket", "key", "secret")).await;
        assert_eq!(bucket.expect("they are right").endpoint(), expected);
    }
}

#[compio::test]
async fn test_the_bucket_can_be_in_the_host() {
    for (in_host, endpoint, host, path) in [
        (false, "https://s3.test", "s3.test", "/bucket/"),
        (true, "https://s3.test:443/", "bucket.s3.test", "/"),
        (true, "http://s3.test:9000", "bucket.s3.test:9000", "/"),
        (false, "http://[::1]:9000", "[::1]:9000", "/bucket/"),
    ] {
        let mut options = BucketOptions::new(endpoint, "bucket", "key", "secret");
        options.bucket_in_host = in_host;
        let bucket = Bucket::new(options).await.expect("they are right");
        assert_eq!((bucket.0.host.as_bytes(), &*bucket.0.path), (host.as_bytes(), path));
    }
}

#[compio::test]
async fn test_an_error_after_the_status_is_an_error() {
    let (server, bucket) = start().await;
    let count = Rc::new(Cell::new(0));
    let counted = count.clone();
    server.fail(move |asked| {
        if asked.method != "POST" || !asked.query.contains("uploadId") || counted.get() == 2 {
            return Fault::None;
        }
        counted.set(counted.get() + 1);
        Fault::ErrorInAnswer
    });
    let mut upload = bucket.upload("a").await.expect("starts");
    upload.write("0123".into()).await.expect("writes");
    assert_eq!(upload.finish().await, Ok(4));
    assert!(count.get() > 0);
}
