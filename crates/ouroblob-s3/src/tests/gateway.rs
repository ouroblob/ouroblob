use super::*;
use crate::AccessKey;
use crate::client::Client;
use crate::memory::MemoryStore;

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

/// Starts gateways with one store, whose only keys have these rights: whether they can only
/// read, and the buckets.
async fn start_with_rights<const N: usize>(rights: [(bool, Option<&[&str]>); N]) -> [Client; N] {
    let store = MemoryStore::new();
    let clients = rights.map(|(read_only, buckets)| {
        let store = store.clone();
        Client::start_on(
            async move || Ok(store.clone()),
            move |options| {
                options.keys[0].read_only = read_only;
                options.keys[0].buckets =
                    buckets.map(|names| names.iter().map(ToString::to_string).collect());
            },
        )
    });
    let clients = futures_util::future::join_all(clients).await;
    clients.try_into().ok().expect("one for each")
}

#[compio::test]
async fn test_a_key_that_can_only_read() {
    let [full, reader] = start_with_rights([(false, None), (true, None)]).await;
    assert_eq!(full.send("PUT", "/bucket", &[], "").status, 200);
    assert_eq!(full.send("PUT", "/bucket/a", &[], "data").status, 200);
    let created = full.send("POST", "/bucket/b?uploads", &[], "");
    let upload = format!("/bucket/b?uploadId={}", created.text("UploadId").expect("it has one"));
    for uri in ["/", "/bucket", "/bucket?location", "/bucket?uploads", "/bucket/a", &upload] {
        assert_eq!(reader.send("GET", uri, &[], "").status, 200, "{uri}");
    }
    assert_eq!(reader.send("HEAD", "/bucket/a", &[], "").status, 200);
    for (method, uri) in [
        ("PUT", "/bucket"),
        ("PUT", "/other"),
        ("DELETE", "/bucket"),
        ("POST", "/bucket?delete"),
        ("PUT", "/bucket/a"),
        ("PUT", "/bucket/a?acl"),
        ("DELETE", "/bucket/a"),
        ("POST", "/bucket/a?uploads"),
        ("PUT", &format!("{upload}&partNumber=1")),
        ("POST", &upload),
        ("DELETE", &upload),
    ] {
        assert_eq!(reader.send(method, uri, &[], "").error(), (403, "AccessDenied"), "{method} {uri}");
    }
    let copy = [("x-amz-copy-source", "/bucket/a")];
    assert_eq!(reader.send("PUT", "/bucket/c", &copy, "").error(), (403, "AccessDenied"));
    assert_eq!(full.send("GET", "/bucket/a", &[], "").body, "data");
}

#[compio::test]
async fn test_a_key_for_some_buckets() {
    let rights = [(false, None), (false, Some(&["one", "logs-*"][..])), (false, Some(&[][..]))];
    let [full, some, none] = start_with_rights(rights).await;
    for bucket in ["one", "one-more", "logs-1", "logs", "my-logs-1"] {
        assert_eq!(full.send("PUT", &format!("/{bucket}"), &[], "").status, 200);
        assert_eq!(full.send("PUT", &format!("/{bucket}/a"), &[], "data").status, 200);
    }
    // It doesn't hear of the others
    let list = some.send("GET", "/", &[], "").body;
    let names: Vec<_> = list.split("<Name>").skip(1).filter_map(|rest| rest.split('<').next()).collect();
    assert_eq!(names, ["logs-1", "one"]);
    assert!(!none.send("GET", "/", &[], "").body.contains("<Name>"));
    for (bucket, status) in
        [("one", 200), ("logs-1", 200), ("one-more", 403), ("logs", 403), ("missing", 403)]
    {
        assert_eq!(some.send("GET", &format!("/{bucket}"), &[], "").status, status, "{bucket}");
        assert_eq!(some.send("GET", "/a", &[("host", &format!("{bucket}.s3.test"))], "").status, status);
        assert_eq!(some.send("PUT", &format!("/{bucket}/b"), &[], "b").status, status, "{bucket}");
        assert_eq!(none.send("GET", &format!("/{bucket}/a"), &[], "").error(), (403, "AccessDenied"));
        // What it copies must be its own, too
        let copy = format!("{bucket}/a");
        let copied = some.send("PUT", "/one/copy", &[("x-amz-copy-source", &copy)], "");
        assert_eq!(copied.status, status, "{bucket}");
    }
    assert_eq!(some.send("PUT", "/logs-2", &[], "").status, 200);
    assert_eq!(some.send("PUT", "/new", &[], "").error(), (403, "AccessDenied"));
    assert_eq!(some.send("DELETE", "/one-more", &[], "").error(), (403, "AccessDenied"));
    let copy = [("x-amz-copy-source", "one-more/a")];
    let created = some.send("POST", "/one/b?uploads", &[], "");
    let upload = created.text("UploadId").expect("it has one");
    let part = some.send("PUT", &format!("/one/b?partNumber=1&uploadId={upload}"), &copy, "");
    assert_eq!(part.error(), (403, "AccessDenied"));
}

#[test]
fn test_names_of_buckets_with_a_star() {
    let allows = |pattern: &str, bucket| {
        AccessKey { buckets: Some(vec![pattern.to_owned()]), ..AccessKey::new("a", "b") }.allows(bucket)
    };
    assert!(["*", "abab", "ab*", "*ab", "ab*ab", "a*b"].iter().all(|pattern| allows(pattern, "abab")));
    assert!(!["", "aba", "b*", "*a", "aba*bab"].iter().any(|pattern| allows(pattern, "abab")));
}
