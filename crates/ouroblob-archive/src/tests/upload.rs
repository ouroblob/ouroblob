use std::cell::Cell;
use std::net::Ipv4Addr;
use std::rc::Rc;
use std::time::Duration;

use ouroblob_test_bucket::Fault;
use ouroblob_test_bucket::TestBucket;

use super::*;
use crate::BucketOptions;

async fn start() -> (TestBucket, Bucket) {
    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    let mut options = BucketOptions::new(format!("http://{}", server.address()), "bucket", "key", "secret");
    options.patience = Duration::from_secs(2);
    (server, Bucket::new(options).await.expect("they are right"))
}

fn data(length: usize) -> Bytes {
    (0..length).map(|index| ((index * 31) >> 7) as u8).collect::<Vec<_>>().into()
}

/// Writes it in pieces that don't fit the parts.
async fn write(bucket: &Bucket, name: &str, data: &Bytes) -> Result<u64, Error> {
    let mut upload = bucket.upload(name).await?;
    for piece in data.chunks(3_000_000) {
        upload.write(data.slice_ref(piece)).await?;
    }
    upload.finish().await
}

#[compio::test]
async fn test_a_large_object_is_written_in_parts() {
    let (server, bucket) = start().await;
    for length in [0, 1, PART, PART + 1, 6 * PART + 5] {
        let data = data(length);
        assert_eq!(write(&bucket, "a", &data).await, Ok(length as u64));
        assert!(server.get("a") == Some(data), "{length}");
        let asked = server.take_asked();
        let parts = asked.iter().filter(|asked| asked.method == "PUT").count();
        assert_eq!(parts, length.div_ceil(PART).max(1));
        server.set("a", None);
    }
    assert_eq!(server.uploads(), 0);
    assert!(server.most_at_once() <= AT_ONCE);
}

#[compio::test]
async fn test_it_is_written_although_requests_fail() {
    let faults = [
        Fault::Refuse(503, "SlowDown"),
        Fault::Drop,
        Fault::Lose,
        Fault::Late(Duration::from_millis(2500)),
        Fault::Cut,
        Fault::Twice,
        Fault::ErrorInAnswer,
    ];
    let (server, bucket) = start().await;
    let data = data(2 * PART + 5);
    for fault in faults {
        // Each third request fails, whatever it is
        let count = Cell::new(0);
        server.fail(move |_| {
            count.set(count.get() + 1);
            if count.get() % 3 == 0 { fault } else { Fault::None }
        });
        assert_eq!(write(&bucket, "a", &data).await, Ok(data.len() as u64), "{fault:?}");
        assert!(server.get("a") == Some(data.clone()), "{fault:?}");
        server.set("a", None);
    }
}

#[compio::test]
async fn test_an_answer_to_the_end_that_is_lost() {
    let (server, bucket) = start().await;
    let lost = Rc::new(Cell::new(false));
    let is_lost = lost.clone();
    server.fail(move |asked| {
        let is_end = asked.method == "POST" && asked.query.starts_with("uploadId");
        if is_end && !is_lost.replace(true) { Fault::Lose } else { Fault::None }
    });
    // The second time, there is no such upload any more
    assert_eq!(write(&bucket, "a", &data(5)).await, Ok(5));
    assert!(lost.get());
}

#[compio::test]
async fn test_an_upload_that_fails_can_be_aborted() {
    let (server, bucket) = start().await;
    let mut upload = bucket.upload("a").await.expect("starts");
    server.fail(|asked| if asked.method == "PUT" { Fault::Refuse(403, "AccessDenied") } else { Fault::None });
    let mut result = Ok(());
    for _ in 0..6 {
        result = result.and(upload.write(data(PART)).await);
    }
    assert!(matches!(result, Err(Error::Refused { status: 403, .. })), "{result:?}");
    assert_eq!(server.uploads(), 1);
    upload.abort().await.expect("aborts");
    assert_eq!((server.uploads(), server.names().len()), (0, 0));
}

#[compio::test]
async fn test_an_upload_replaces_nothing_if_the_server_knows_how() {
    let (server, bucket) = start().await;
    server.set("a", Some("other".into()));
    let result = write(&bucket, "a", &data(6)).await;
    assert!(matches!(result, Err(Error::Refused { status: 412, .. })), "{result:?}");
    assert_eq!(server.get("a").expect("it is there"), "other");
    // One that doesn't says so the first time, or doesn't look at it
    let mut is_first = true;
    server.fail(move |asked| {
        let is_end = asked.method == "POST" && asked.query.starts_with("uploadId");
        if is_end && std::mem::replace(&mut is_first, false) {
            return Fault::Refuse(501, "NotImplemented");
        }
        Fault::None
    });
    assert_eq!(write(&bucket, "b", &data(6)).await, Ok(6));
    assert_eq!(server.get("b"), Some(data(6)));
}

/// Somebody else's object, or one that is cut off, is not the one that was written.
#[compio::test]
async fn test_another_object_with_that_name_is_not_the_finished_one() {
    let (server, bucket) = start().await;
    let other = server.clone();
    server.fail(move |asked| {
        if asked.method == "POST" && asked.query.starts_with("uploadId") {
            other.set("a", Some(data(4)));
            return Fault::Drop;
        }
        Fault::None
    });
    let written = write(&bucket, "a", &data(5)).await;
    assert!(matches!(written, Err(Error::Unavailable(_))), "{written:?}");
}
