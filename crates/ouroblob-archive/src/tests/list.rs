use std::net::Ipv4Addr;
use std::time::Duration;

use ouroblob_test_bucket::TestBucket;

use super::*;
use crate::BucketOptions;

async fn start() -> (TestBucket, Bucket) {
    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    let options = BucketOptions::new(format!("http://{}", server.address()), "bucket", "key", "secret");
    (server, Bucket::new(options).await.expect("they are right"))
}

#[compio::test]
async fn test_objects_are_listed_page_by_page() {
    let (server, bucket) = start().await;
    assert_eq!(bucket.list("", "").await, Ok(ObjectList { objects: Vec::new(), has_more: false }));
    for index in 0..2500 {
        server.set(&format!("a/{index:05}"), Some("0123".into()));
    }
    server.set("b", Some("".into()));
    let (mut names, mut after) = (Vec::new(), String::new());
    loop {
        let list = bucket.list("a/", &after).await.expect("lists");
        let first = list.objects.first().expect("it has some");
        assert_eq!(first.length, 4);
        assert!(first.written.elapsed().expect("not in the future") < Duration::from_secs(60));
        names.extend(list.objects.into_iter().map(|object| object.name));
        if !list.has_more {
            break;
        }
        after.clone_from(names.last().expect("it has some"));
    }
    assert_eq!(names, (0..2500).map(|index| format!("a/{index:05}")).collect::<Vec<_>>());
}

#[compio::test]
async fn test_uploads_that_were_left_are_found() {
    let (server, bucket) = start().await;
    for name in ["a/1", "a/1", "a/2", "b"] {
        drop(bucket.upload(name).await.expect("starts"));
    }
    let uploads = bucket.uploads("a/").await.expect("lists").uploads;
    assert_eq!(uploads.iter().map(|upload| &*upload.name).collect::<Vec<_>>(), ["a/1", "a/1", "a/2"]);
    for upload in uploads {
        assert!(upload.started.elapsed().expect("not in the future") < Duration::from_secs(60));
        bucket.upload_abort(&upload.name, &upload.id).await.expect("aborts");
        bucket.upload_abort(&upload.name, &upload.id).await.expect("it is gone already");
    }
    assert_eq!(server.uploads(), 1);
}

#[test]
fn test_times() {
    let time = parse_basic("20130524T010203Z").expect("a time");
    for text in ["2013-05-24T01:02:03.000Z", "2013-05-24T01:02:03Z", "2013-05-24T01:02:03.123456Z"] {
        assert_eq!(parse_time(text), Ok(time), "{text}");
    }
    assert!(matches!(parse_time("yesterday"), Err(Error::Unavailable(_))));
}
