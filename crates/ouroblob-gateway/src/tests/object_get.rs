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
