use super::*;
use crate::client::Client;

#[compio::test]
async fn test_only_signed_requests_get_in() {
    let client = Client::start().await;
    assert_eq!(client.send_unsigned("GET", "/bucket", &[], "").error(), (403, "AccessDenied"));
    assert_eq!(client.send_unsigned("GET", "/-/healthy", &[], "").body, "ok\n");
    // With the host of a bucket it is an object
    let answer = client.send_unsigned("GET", "/-/healthy", &[("host", "bucket.s3.test")], "");
    assert_eq!(answer.error(), (403, "AccessDenied"));
    let answer = client.send("DELETE", "/", &[], "");
    assert_eq!(answer.error(), (405, "MethodNotAllowed"));
    assert_eq!(answer.header("x-amz-request-id"), answer.text("RequestId"));
    assert_eq!(answer.header("content-type"), Some("application/xml"));
}

#[compio::test]
async fn test_wrong_uris() {
    let client = Client::start().await;
    assert_eq!(client.send("GET", "/-/healthy/", &[], "").error(), (400, "InvalidBucketName"));
    assert_eq!(client.send_unsigned("GET", "/bucket/%ff", &[], "").error(), (400, "InvalidURI"));
}

#[compio::test]
async fn test_a_client_that_still_sends_hears_the_error() {
    let client = Client::start().await;
    let answer = client.send_unsigned("PUT", "/bucket/a", &[], &"a".repeat(20 << 20));
    assert_eq!(answer.error(), (403, "AccessDenied"));
}

fn find<'a>(host: &'a str, path: &'a str) -> Result<Address<'a>, Code> {
    Address::find(host, path, Some("s3.example.com")).map_err(|error| error.code)
}

#[test]
fn test_the_bucket_is_in_the_path() {
    for host in ["localhost:9000", "s3.example.com", "S3.example.com:80", "[::1]:80", "bucket.other.com"] {
        assert_eq!(find(host, "/"), Ok(Address::Service));
        assert_eq!(find(host, "/bucket"), Ok(Address::Bucket("bucket")));
        assert_eq!(find(host, "/bucket/"), Ok(Address::Bucket("bucket")));
        assert_eq!(find(host, "/bucket//a/../b/"), Ok(Address::Object("bucket", "/a/../b/")));
    }
}

#[test]
fn test_the_bucket_is_in_the_host() {
    for host in ["my.bucket.s3.example.com", "my.bucket.S3.example.com:9000"] {
        assert_eq!(find(host, "/"), Ok(Address::Bucket("my.bucket")));
        assert_eq!(find(host, "/a/b"), Ok(Address::Object("my.bucket", "a/b")));
    }
    assert_eq!(Address::find("a.b", "/bucket", None), Ok(Address::Bucket("bucket")));
}

#[test]
fn test_names_are_checked() {
    for bucket in
        ["ab", "Bucket", "-bucket", "bucket-", "buc..ket", "buc_ket", "1.2.3.4", "-", &"a".repeat(64)]
    {
        assert_eq!(find("host", &format!("/{bucket}/a")), Err(Code::InvalidBucketName), "{bucket}");
    }
    find("host", &format!("/bucket/{}", "a".repeat(1024))).expect("it is just short enough");
    let long = format!("/bucket/{}", "a".repeat(1025));
    assert_eq!(find("host", &long), Err(Code::KeyTooLongError));
}

#[compio::test]
async fn test_requests_are_counted_by_what_they_are_about() {
    // Other tests add to them at the same time
    let value = |line: &str| -> f64 {
        let mut page = Page::default();
        metrics(&mut page);
        let text = page.into_text();
        let value = text.lines().find_map(|found| found.strip_prefix(line)?.strip_prefix(' '));
        value.unwrap_or_else(|| panic!("{line} is not in\n{text}")).parse().expect("a number")
    };
    let lines = [
        ("ouroblob_gateway_requests_total{kind=\"put\",result=\"done\"}", 1.0),
        ("ouroblob_gateway_requests_total{kind=\"get\",result=\"refused\"}", 1.0),
        ("ouroblob_gateway_requests_total{kind=\"list\",result=\"done\"}", 2.0),
        ("ouroblob_gateway_requests_seconds_count{kind=\"put\"}", 1.0),
        ("ouroblob_gateway_bytes_total{direction=\"received\"}", 5.0),
        ("ouroblob_gateway_bytes_total{direction=\"sent\"}", 100.0),
    ];
    let before = lines.map(|(line, _)| value(line));
    let client = Client::start().await;
    assert_eq!(client.send("PUT", "/bucket", &[], "").status, 200);
    assert_eq!(client.send("PUT", "/bucket/name", &[], "bytes").status, 200);
    assert_eq!(client.send("GET", "/bucket/other", &[], "").status, 404);
    assert_eq!(client.send("GET", "/bucket", &[], "").status, 200);
    assert_eq!(client.send("GET", "/", &[], "").status, 200);
    for ((line, least), before) in lines.into_iter().zip(before) {
        assert!(value(line) >= before + least, "{line}: {before}, {}", value(line));
    }
}
