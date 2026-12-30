use std::time::Duration;

use hyper::header::HeaderName;

use super::*;
use crate::client::Client;

#[test]
fn test_ranges_are_read() {
    assert_eq!(parse_range("0-9"), Some(Range::Between(0, 9)));
    assert_eq!(parse_range("10-"), Some(Range::From(10)));
    assert_eq!(parse_range("-10"), Some(Range::Last(10)));
    for text in ["", "-", "a-", "9-0", "+1-2", "0-1,3-4", "1"] {
        assert_eq!(parse_range(text), None, "{text}");
    }
}

#[compio::test]
async fn test_ranges_and_conditions_of_reads() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let put = client.send("PUT", "/bucket/a", &[], "0123456789");
    let etag = put.header("etag").expect("it is written");
    let get = |headers: &[(&str, &str)]| {
        let answer = client.send("GET", "/bucket/a", headers, "");
        (answer.status, answer.header("content-range").map(str::to_owned), answer.body)
    };
    let part = |range: &str, body: &str| (206, Some(format!("bytes {range}/10")), body.to_owned());
    let whole = (200, None, "0123456789".to_owned());
    assert_eq!(get(&[("range", "bytes=2-4")]), part("2-4", "234"));
    assert_eq!(get(&[("range", "bytes=-3")]), part("7-9", "789"));
    assert_eq!(get(&[("range", "bytes=8-99"), ("if-match", etag)]), part("8-9", "89"));
    assert_eq!(get(&[("range", "bytes=8-99"), ("if-range", etag)]), part("8-9", "89"));
    assert_eq!(get(&[("range", "bytes=8-99"), ("if-range", "\"b\"")]), whole);
    assert_eq!(get(&[("range", "lines=1-2")]), whole);
    assert_eq!(get(&[("if-none-match", etag)]), (304, None, String::new()));
    let error = |headers: &[(&str, &str)]| {
        let answer = client.send("GET", "/bucket/a", headers, "");
        (answer.status, answer.text("Code").unwrap_or_default().to_owned())
    };
    assert_eq!(error(&[("range", "bytes=10-")]), (416, "InvalidRange".into()));
    assert_eq!(error(&[("range", "bytes=10-"), ("if-match", "b")]), (412, "PreconditionFailed".into()));
    let head = client.send("HEAD", "/bucket/a", &[("range", "bytes=2-4")], "");
    assert_eq!((head.status, head.header("content-length")), (206, Some("3")));
}

#[compio::test]
async fn test_an_object_is_its_only_part() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/a", &[], "0123456789");
    client.send("PUT", "/bucket/empty", &[], "");
    let part = client.send("GET", "/bucket/a?partNumber=1", &[], "");
    assert_eq!((part.status, part.header("content-range")), (206, Some("bytes 0-9/10")));
    assert_eq!(client.send("GET", "/bucket/empty?partNumber=1", &[], "").status, 200);
    let answer = client.send("GET", "/bucket/a?partNumber=2", &[], "");
    assert_eq!(answer.error(), (416, "InvalidPartNumber"));
}

/// Makes a bucket, and an object of the parts 2 and 5, with 5 MiB and 3 bytes. Their
/// checksums are combined to that of the object.
async fn client() -> Client {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let upload = client.send("POST", "/bucket/a?uploads", &[], "");
    let upload = format!("/bucket/a?uploadId={}", upload.text("UploadId").expect("it is made"));
    let mut parts = String::new();
    for (number, data, sum) in [(2, "1".repeat(5 << 20), "JCnBsQ=="), (5, "end".to_owned(), "APwzsQ==")] {
        let sum = [("x-amz-checksum-crc32", sum)];
        let answer = client.send("PUT", &format!("{upload}&partNumber={number}"), &sum, &data);
        let etag = answer.header("etag").unwrap_or_else(|| panic!("{}", answer.body));
        parts += &format!("<Part><ETag>{etag}</ETag><PartNumber>{number}</PartNumber></Part>");
    }
    let document = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>");
    assert_eq!(client.send("POST", &upload, &[], &document).status, 200);
    client
}

#[compio::test]
async fn test_a_part_is_read_as_it_was_uploaded() {
    let client = client().await;
    let enabled = [("x-amz-checksum-mode", "ENABLED")];
    for method in ["GET", "HEAD"] {
        let part = client.send(method, "/bucket/a?partNumber=5", &enabled, "");
        assert_eq!((part.status, part.header("content-length")), (206, Some("3")));
        assert_eq!(part.header("content-range"), Some("bytes 5242880-5242882/5242883"));
        assert_eq!(part.header("x-amz-mp-parts-count"), Some("2"));
        assert_eq!(part.header("x-amz-checksum-crc32"), Some("APwzsQ=="));
        assert_eq!(part.header("x-amz-checksum-type"), Some("FULL_OBJECT"));
        assert_eq!(part.body, if method == "GET" { "end" } else { "" });
    }
    let first = client.send("GET", "/bucket/a?partNumber=2", &[], "");
    assert_eq!((first.status, first.body.len()), (206, 5 << 20));
    assert_eq!(first.header("x-amz-checksum-crc32"), None);
    let whole = client.send("HEAD", "/bucket/a", &[], "");
    assert_eq!(whole.header("x-amz-mp-parts-count"), None);
}

#[compio::test]
async fn test_a_part_that_is_not_there() {
    let client = client().await;
    for number in ["1", "3", "6", "", "x"] {
        let answer = client.send("GET", &format!("/bucket/a?partNumber={number}"), &[], "");
        assert_eq!(answer.error(), (416, "InvalidPartNumber"), "{number}");
    }
    let range = client.send("GET", "/bucket/a?partNumber=2", &[("range", "bytes=0-1")], "");
    assert_eq!(range.error(), (400, "InvalidRequest"));
    let unwanted = client.send("GET", "/bucket/a?partNumber=2", &[("if-match", "b")], "");
    assert_eq!(unwanted.error(), (412, "PreconditionFailed"));
}

#[compio::test]
async fn test_the_parts_are_listed_in_pages() {
    let client = client().await;
    let list = |limit, marker| {
        let wanted = ("x-amz-object-attributes", "ObjectParts");
        let headers = [wanted, ("x-amz-max-parts", limit), ("x-amz-part-number-marker", marker)];
        client.send("GET", "/bucket/a?attributes", &headers, "")
    };
    let first = list("1", "0");
    assert_eq!((first.text("PartsCount"), first.text("IsTruncated")), (Some("2"), Some("true")));
    assert_eq!((first.text("PartNumber"), first.text("Size")), (Some("2"), Some("5242880")));
    assert_eq!(first.text("NextPartNumberMarker"), Some("2"));
    let second = list("1", "2");
    assert_eq!((second.text("PartNumber"), second.text("IsTruncated")), (Some("5"), Some("false")));
    assert_eq!(second.text("ChecksumCRC32"), Some("APwzsQ=="));
    assert_eq!(list("x", "0").error(), (400, "InvalidArgument"));
    client.send("PUT", "/bucket/a", &[], "at once");
    assert_eq!(list("1", "0").text("ObjectParts"), None);
}

#[compio::test]
async fn test_settings_of_an_object_are_not_its_data() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/a", &[], "data");
    let tags = client.send("GET", "/bucket/a?tagging", &[], "");
    assert_eq!((tags.status, tags.text("TagSet")), (200, Some("")));
    let acl = client.send("GET", "/bucket/a?acl", &[], "");
    assert_eq!(acl.text("Permission"), Some("FULL_CONTROL"));
    let wanted = [("x-amz-object-attributes", "ETag, ObjectSize,Checksum")];
    let attributes = client.send("GET", "/bucket/a?attributes", &wanted, "");
    assert_eq!((attributes.text("ObjectSize"), attributes.text("StorageClass")), (Some("4"), None));
    assert_eq!(client.send("GET", "/bucket/a?retention", &[], "").error(), (400, "InvalidRequest"));
    assert_eq!(client.send("GET", "/bucket/a?torrent", &[], "").error(), (501, "NotImplemented"));
    assert_eq!(client.send("GET", "/bucket/b?tagging", &[], "").error(), (404, "NoSuchKey"));
}

const BEFORE: &str = "Fri, 24 May 2013 00:00:00 GMT";
const SAME: &str = "Fri, 24 May 2013 00:00:01 GMT";
const AFTER: &str = "Fri, 24 May 2013 00:00:02 GMT";

fn object() -> Object {
    let modified = UNIX_EPOCH + Duration::from_millis(1_369_353_601_500);
    let (headers, metadata) = Default::default();
    Object {
        size: 1,
        etag: "a-1".into(),
        checksum: None,
        modified,
        headers,
        metadata,
        tags: Default::default(),
        parts: Vec::new(),
    }
}

fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let pairs = pairs.iter();
    pairs.map(|(name, value)| (HeaderName::from_static(name), value.parse().expect("a value"))).collect()
}

#[test]
fn test_one_condition() {
    for (name, value, verdict) in [
        ("if-match", "\"a-1\"", Verdict::Read),
        ("if-match", "a-1", Verdict::Read),
        ("if-match", "*", Verdict::Read),
        ("if-match", "\"b\", \"a-1\"", Verdict::Read),
        ("if-match", "\"b\"", Verdict::Failed),
        ("if-none-match", "\"b\"", Verdict::Read),
        ("if-none-match", "W/\"a-1\"", Verdict::NotModified),
        ("if-none-match", "*", Verdict::NotModified),
        ("if-modified-since", BEFORE, Verdict::Read),
        ("if-modified-since", SAME, Verdict::NotModified),
        ("if-modified-since", "yesterday", Verdict::Read),
        ("if-unmodified-since", BEFORE, Verdict::Failed),
        ("if-unmodified-since", SAME, Verdict::Read),
    ] {
        assert_eq!(check_conditions(&headers(&[(name, value)]), "", &object()), verdict, "{name}: {value}");
    }
}

#[test]
fn test_an_etag_counts_more_than_a_date() {
    let both = headers(&[("if-match", "a-1"), ("if-unmodified-since", BEFORE)]);
    assert_eq!(check_conditions(&both, "", &object()), Verdict::Read);
    let both = headers(&[("if-none-match", "b"), ("if-modified-since", AFTER)]);
    assert_eq!(check_conditions(&both, "", &object()), Verdict::Read);
}

#[test]
fn test_the_headers_can_have_a_prefix() {
    let headers = headers(&[("x-amz-copy-source-if-match", "b"), ("if-match", "a-1")]);
    assert_eq!(check_conditions(&headers, "x-amz-copy-source-", &object()), Verdict::Failed);
}

#[test]
fn test_a_range_of_the_same_object() {
    assert!(allows_range(&HeaderMap::new(), &object()));
    for (value, allowed) in [("\"a-1\"", true), ("\"b\"", false), (SAME, true), (AFTER, false)] {
        assert_eq!(allows_range(&headers(&[("if-range", value)]), &object()), allowed, "{value}");
    }
}
