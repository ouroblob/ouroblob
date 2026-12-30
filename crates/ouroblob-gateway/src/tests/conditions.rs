use std::time::Duration;

use hyper::header::HeaderName;

use super::*;

const BEFORE: &str = "Fri, 24 May 2013 00:00:00 GMT";
const SAME: &str = "Fri, 24 May 2013 00:00:01 GMT";
const AFTER: &str = "Fri, 24 May 2013 00:00:02 GMT";

fn object() -> Object {
    let modified = UNIX_EPOCH + Duration::from_millis(1_369_353_601_500);
    let (headers, metadata) = Default::default();
    Object { size: 1, etag: "a-1".into(), checksum: None, modified, headers, metadata, parts: Vec::new() }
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
        assert_eq!(check(&headers(&[(name, value)]), "", &object()), verdict, "{name}: {value}");
    }
}

#[test]
fn test_an_etag_counts_more_than_a_date() {
    let both = headers(&[("if-match", "a-1"), ("if-unmodified-since", BEFORE)]);
    assert_eq!(check(&both, "", &object()), Verdict::Read);
    let both = headers(&[("if-none-match", "b"), ("if-modified-since", AFTER)]);
    assert_eq!(check(&both, "", &object()), Verdict::Read);
}

#[test]
fn test_the_headers_can_have_a_prefix() {
    let headers = headers(&[("x-amz-copy-source-if-match", "b"), ("if-match", "a-1")]);
    assert_eq!(check(&headers, "x-amz-copy-source-", &object()), Verdict::Failed);
}

#[test]
fn test_a_range_of_the_same_object() {
    assert!(allows_range(&HeaderMap::new(), &object()));
    for (value, allowed) in [("\"a-1\"", true), ("\"b\"", false), (SAME, true), (AFTER, false)] {
        assert_eq!(allows_range(&headers(&[("if-range", value)]), &object()), allowed, "{value}");
    }
}
