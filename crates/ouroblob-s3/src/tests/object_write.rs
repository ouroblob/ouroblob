use std::time::Duration;
use std::time::SystemTime;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use md5::Digest;
use md5::Md5;

use super::*;
use crate::client::Client;

async fn client() -> Client {
    let client = Client::start().await;
    assert_eq!(client.send("PUT", "/bucket", &[], "").status, 200);
    client
}

#[compio::test]
async fn test_an_object_comes_back_with_its_headers() {
    let client = client().await;
    let headers = [
        ("content-type", "text/plain"),
        ("content-encoding", "aws-chunked, deflate, gzip"),
        ("cache-control", "no-cache"),
        ("x-amz-meta-name", "é"),
        ("x-amz-checksum-crc32", "y/Q5Jg=="),
        ("content-md5", "JfnnlDI7RTiF9RgfG2JNCw=="),
    ];
    let put = client.send("PUT", "/bucket/a%20b/c", &headers, "123456789");
    assert_eq!((put.status, put.header("etag")), (200, Some("\"25f9e794323b453885f5181f1b624d0b\"")));
    assert_eq!(put.header("x-amz-checksum-crc32"), Some("y/Q5Jg=="));
    for method in ["GET", "HEAD"] {
        let answer = client.send(method, "/bucket/a%20b/c", &[], "");
        assert_eq!((answer.status, answer.header("content-length")), (200, Some("9")));
        assert_eq!(answer.body, if method == "GET" { "123456789" } else { "" });
        assert_eq!(answer.header("etag"), put.header("etag"));
        assert_eq!(answer.header("content-type"), Some("text/plain"));
        assert_eq!(answer.header("content-encoding"), Some("deflate, gzip"));
        assert_eq!(answer.header("cache-control"), Some("no-cache"));
        assert_eq!(answer.header("x-amz-meta-name"), Some("é"));
        assert!(answer.header("last-modified").is_some());
    }
    let answer = client.send("GET", "/bucket/a%20b/c?response-content-type=a%2Fb", &[], "");
    assert_eq!(answer.header("content-type"), Some("a/b"));
    let answer = client.send("GET", "/bucket/a%20b/c?response-content-type=a%0Ab", &[], "");
    assert_eq!(answer.error(), (400, "InvalidArgument"));
}

#[compio::test]
async fn test_a_wrong_body_leaves_nothing() {
    let client = client().await;
    for (header, code) in [
        (("content-md5", "1B2M2Y8AsgTpgAmY7PhCfg=="), "BadDigest"),
        (("content-md5", "1B2M"), "InvalidDigest"),
        (("x-amz-checksum-sha1", "AAAA"), "BadDigest"),
        (("x-amz-meta-a", &"a".repeat(2048)), "MetadataTooLarge"),
        (("x-amz-storage-class", "GLACIER"), "InvalidStorageClass"),
        (("x-amz-content-sha256", &"0".repeat(64)), "XAmzContentSHA256Mismatch"),
    ] {
        assert_eq!(client.send("PUT", "/bucket/a", &[header], "123").error(), (400, code), "{header:?}");
    }
    let encrypted = [("x-amz-server-side-encryption", "aws:kms")];
    assert_eq!(client.send("PUT", "/bucket/a", &encrypted, "123").error(), (501, "NotImplemented"));
    assert_eq!(client.send("PUT", "/bucket/a?tagging", &[], "123").error(), (400, "MalformedXML"));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").error(), (404, "NoSuchKey"));
    assert_eq!(client.send("PUT", "/other/a", &[], "").error(), (404, "NoSuchBucket"));
}

/// Or its objects would look a month old, and be deleted by a rule at once.
#[compio::test]
async fn test_a_gateway_whose_clock_is_a_month_behind_stores_nothing() {
    let client = client().await;
    let month = Duration::from_secs(31 * 24 * 60 * 60);
    let put = client.send_at(SystemTime::now() + month, "PUT", "/bucket/a", &[], "123");
    assert_eq!(put.error(), (403, "RequestTimeTooSkewed"));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").error(), (404, "NoSuchKey"));
}

#[compio::test]
async fn test_a_body_in_chunks() {
    let client = client().await;
    let body = "4\r\n1234\r\n5\r\n56789\r\n0\r\nx-amz-checksum-crc32:y/Q5Jg==\r\n\r\n";
    let headers = |length| {
        [
            ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
            ("x-amz-decoded-content-length", length),
            ("x-amz-trailer", "x-amz-checksum-crc32"),
        ]
    };
    let put = client.send("PUT", "/bucket/a", &headers("9"), body);
    assert_eq!((put.status, put.header("x-amz-checksum-crc32")), (200, Some("y/Q5Jg==")));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").body, "123456789");
    for length in ["8", "10"] {
        assert_eq!(client.send("PUT", "/bucket/a", &headers(length), body).error(), (400, "IncompleteBody"));
    }
    assert_eq!(client.send("PUT", "/bucket/a", &headers("x"), body).error(), (411, "MissingContentLength"));
    let wrong = body.replace("y/Q5", "y/Q6");
    assert_eq!(client.send("PUT", "/bucket/a", &headers("9"), &wrong).error(), (400, "BadDigest"));
}

#[compio::test]
async fn test_conditions_of_writes() {
    let client = client().await;
    let put = |name, value| client.send("PUT", "/bucket/a", &[(name, value)], "1");
    assert_eq!(put("if-match", "\"a\"").error(), (404, "NoSuchKey"));
    let etag = put("if-none-match", "*");
    let etag = etag.header("etag").expect("it is written");
    assert_eq!(put("if-none-match", "*").error(), (412, "PreconditionFailed"));
    assert_eq!(put("if-match", "\"a\"").error(), (412, "PreconditionFailed"));
    assert_eq!(put("if-match", etag).status, 200);
    assert_eq!(put("if-none-match", etag).error(), (501, "NotImplemented"));
}

#[compio::test]
async fn test_an_object_is_deleted() {
    let client = client().await;
    client.send("PUT", "/bucket/a", &[], "1");
    let delete = |uri, headers: &[(&str, &str)]| client.send("DELETE", uri, headers, "").status;
    assert_eq!(delete("/bucket/a?torrent", &[]), 501);
    assert_eq!(delete("/bucket/a?versionId=1", &[]), 404);
    assert_eq!(delete("/bucket/a", &[("if-match", "a")]), 412);
    assert_eq!(delete("/bucket/a", &[("x-amz-if-match-size", "1")]), 501);
    assert_eq!(client.send("HEAD", "/bucket/a", &[], "").status, 200);
    for _ in 0..2 {
        assert_eq!(delete("/bucket/a", &[]), 204);
    }
    assert_eq!(client.send("HEAD", "/bucket/a", &[], "").status, 404);
}

#[compio::test]
async fn test_a_client_may_ask_before_it_sends_a_body() {
    let client = client().await;
    let answer = client.send("PUT", "/bucket/a", &[("expect", "100-continue")], "123");
    assert_eq!(answer.status, 100);
    assert!(answer.body.starts_with("HTTP/1.1 200 OK"), "{}", answer.body);
    assert_eq!(client.send("GET", "/bucket/a", &[], "").body, "123");
}

#[compio::test]
async fn test_a_checksum_comes_back_if_the_client_wants_it() {
    let client = client().await;
    client.send("PUT", "/bucket/a", &[("x-amz-checksum-crc32", "y/Q5Jg==")], "123456789");
    let wanted = ("x-amz-checksum-mode", "ENABLED");
    for method in ["GET", "HEAD"] {
        let answer = client.send(method, "/bucket/a", &[wanted], "");
        assert_eq!(answer.header("x-amz-checksum-crc32"), Some("y/Q5Jg=="));
        assert_eq!(answer.header("x-amz-checksum-type"), Some("FULL_OBJECT"));
        for headers in [&[][..], &[wanted, ("range", "bytes=0-7")]] {
            let answer = client.send(method, "/bucket/a", headers, "");
            assert_eq!(answer.header("x-amz-checksum-crc32"), None);
        }
    }
    let part = client.send("GET", "/bucket/a?partNumber=1", &[wanted], "");
    assert_eq!(part.header("x-amz-checksum-crc32"), Some("y/Q5Jg=="));
    let wanted = [("x-amz-object-attributes", "Checksum")];
    let attributes = client.send("GET", "/bucket/a?attributes", &wanted, "");
    assert_eq!(attributes.text("ChecksumCRC32"), Some("y/Q5Jg=="));
}

#[compio::test]
async fn test_an_object_is_deleted_if_it_has_the_etag() {
    let client = client().await;
    let delete = |etag| client.send("DELETE", "/bucket/a", &[("if-match", etag)], "");
    for etag in ["\"other\"", "*"] {
        assert_eq!(delete(etag).error(), (404, "NoSuchKey"));
    }
    let put = client.send("PUT", "/bucket/a", &[], "1");
    assert_eq!(delete("\"other\"").error(), (412, "PreconditionFailed"));
    assert_eq!(delete(put.header("etag").expect("it is written")).status, 204);
    assert_eq!(client.send("HEAD", "/bucket/a", &[], "").status, 404);
    client.send("PUT", "/bucket/a", &[], "1");
    assert_eq!(delete("*").status, 204);
    assert_eq!(client.send("HEAD", "/bucket/a", &[], "").status, 404);
}

async fn client_with_source() -> Client {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let headers = [("content-type", "text/plain"), ("x-amz-meta-a", "1")];
    assert_eq!(client.send("PUT", "/bucket/a%20%2B", &headers, "0123456789").status, 200);
    client
}

#[test]
fn test_sources_are_read() {
    let find = |value: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(COPY_SOURCE, value.parse().expect("a value"));
        source(&headers).map_err(|error| error.code)
    };
    let object = |name: &str| Ok(("bucket".to_owned(), name.to_owned()));
    assert_eq!(find("bucket/a%2Fb+c"), object("a/b+c"));
    assert_eq!(find("/bucket/a?versionId=null"), object("a"));
    assert_eq!(find("bucket/a?versionId=1"), Err(Code::NoSuchVersion));
    for value in ["bucket", "bucket/", "", "bucket/%ff"] {
        assert_eq!(find(value), Err(Code::InvalidArgument), "{value}");
    }
}

#[compio::test]
async fn test_an_object_is_copied() {
    let client = client_with_source().await;
    let copy = |headers: &[(&str, &str)]| {
        let headers = [headers, &[("x-amz-copy-source", "/bucket/a%20%2B")]].concat();
        client.send("PUT", "/bucket/b", &headers, "")
    };
    let answer = copy(&[]);
    assert_eq!((answer.status, answer.header("etag")), (200, None));
    assert_eq!(answer.text("ETag"), Some("&quot;781e5e245d69b566979b86e28d23f2c7&quot;"));
    let object = client.send("GET", "/bucket/b", &[], "");
    assert_eq!((object.body.as_str(), object.header("x-amz-meta-a")), ("0123456789", Some("1")));
    assert_eq!(object.header("content-type"), Some("text/plain"));
    assert_eq!(copy(&[("x-amz-metadata-directive", "REPLACE"), ("x-amz-meta-b", "2")]).status, 200);
    let object = client.send("GET", "/bucket/b", &[], "");
    assert_eq!((object.header("x-amz-meta-a"), object.header("x-amz-meta-b")), (None, Some("2")));
    for (name, value, status) in [
        ("if-none-match", "*", 412),
        ("x-amz-copy-source-if-match", "b", 412),
        ("x-amz-copy-source-if-none-match", "*", 412),
        ("x-amz-metadata-directive", "MOVE", 400),
    ] {
        assert_eq!(copy(&[(name, value)]).status, status, "{name}");
    }
}

#[compio::test]
async fn test_a_copy_to_itself_needs_other_metadata() {
    let client = client_with_source().await;
    let source = ("x-amz-copy-source", "bucket/a%20%2B");
    let answer = client.send("PUT", "/bucket/a%20%2B", &[source], "");
    assert_eq!(answer.error(), (400, "InvalidRequest"));
    let headers = [source, ("x-amz-metadata-directive", "REPLACE")];
    assert_eq!(client.send("PUT", "/bucket/a%20%2B", &headers, "").status, 200);
    assert_eq!(client.send("GET", "/bucket/a%20%2B", &[], "").body, "0123456789");
}

#[compio::test]
async fn test_a_part_is_copied_from_a_range() {
    let client = client_with_source().await;
    let answer = client.send("POST", "/bucket/b?uploads", &[], "");
    let upload = format!("/bucket/b?uploadId={}", answer.text("UploadId").expect("it is made"));
    let copy = |range| {
        let headers = [("x-amz-copy-source", "bucket/a%20%2B"), ("x-amz-copy-source-range", range)];
        client.send("PUT", &format!("{upload}&partNumber=1"), &headers, "")
    };
    assert_eq!(copy("bytes=8-10").error(), (416, "InvalidRange"));
    assert_eq!(copy("bytes=8-").error(), (400, "InvalidArgument"));
    let part = copy("bytes=8-9");
    let etag = part.text("ETag").expect("it is copied");
    let parts = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    assert_eq!(client.send("POST", &upload, &[], &parts).status, 200);
    assert_eq!(client.send("GET", "/bucket/b", &[], "").body, "89");
}

#[compio::test]
async fn test_a_copy_has_the_checksum_of_the_source_or_another_one() {
    let client = client_with_source().await;
    let sum = ("x-amz-checksum-crc32", "y/Q5Jg==");
    client.send("PUT", "/bucket/a", &[sum], "123456789");
    let source = ("x-amz-copy-source", "bucket/a");
    let answer = client.send("PUT", "/bucket/b", &[source], "");
    assert_eq!(answer.text("ChecksumCRC32"), Some("y/Q5Jg=="), "{}", answer.body);
    let headers = [source, ("x-amz-checksum-algorithm", "CRC64NVME")];
    assert_eq!(client.send("PUT", "/bucket/b", &headers, "").status, 200);
    let object = client.send("HEAD", "/bucket/b", &[("x-amz-checksum-mode", "ENABLED")], "");
    assert_eq!(object.header("x-amz-checksum-crc64nvme"), Some("rosUhgp5mIg="));
}

/// Returns the tags of an object as `key=value`, and how many a HEAD says there are.
fn tags(client: &Client, uri: &str) -> (String, Option<String>) {
    let body = client.send("GET", &format!("{uri}?tagging"), &[], "").body;
    let text = |from: &str, name: &str| {
        let (_, rest) = from.split_once(&format!("<{name}>"))?;
        Some(rest.split_once('<')?.0.to_owned())
    };
    let tags = body.split("<Tag>").skip(1);
    let tags =
        tags.map(|tag| [text(tag, "Key"), text(tag, "Value")].map(Option::unwrap_or_default).join("="));
    let head = client.send("HEAD", uri, &[], "");
    (tags.collect::<Vec<_>>().join(" "), head.header("x-amz-tagging-count").map(str::to_owned))
}

fn tagging(tags: &[(&str, &str)]) -> String {
    let tag = |(key, value): &(&str, &str)| format!("<Tag><Key>{key}</Key><Value>{value}</Value></Tag>");
    format!("<Tagging><TagSet>{}</TagSet></Tagging>", tags.iter().map(tag).collect::<String>())
}

#[compio::test]
async fn test_the_tags_of_an_object_change_without_it() {
    let client = client().await;
    let set = |tags: &[(&str, &str)]| client.send("PUT", "/bucket/a?tagging", &[], &tagging(tags));
    assert_eq!(set(&[("a", "1")]).error(), (404, "NoSuchKey"));
    assert_eq!(
        client.send("PUT", "/bucket/a", &[("x-amz-tagging", "a=1&b%20c&d=%C3%A9")], "123").status,
        200
    );
    assert_eq!(tags(&client, "/bucket/a"), ("a=1 b c= d=é".into(), Some("3".into())));
    let before = client.send("HEAD", "/bucket/a", &[], "").header("last-modified").map(str::to_owned);

    assert_eq!(set(&[("a", "2"), ("e/@", "")]).status, 200);
    assert_eq!(tags(&client, "/bucket/a"), ("a=2 e/@=".into(), Some("2".into())));
    let object = client.send("GET", "/bucket/a", &[], "");
    assert_eq!((object.body.as_str(), object.header("x-amz-tagging-count")), ("123", Some("2")));
    assert_eq!(object.header("last-modified").map(str::to_owned), before);
    assert_eq!(client.send("DELETE", "/bucket/a?tagging", &[], "").status, 204);
    assert_eq!(tags(&client, "/bucket/a"), (String::new(), None));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").body, "123");
    assert_eq!(set(&[]).status, 200);
    assert_eq!(client.send("POST", "/bucket/a?tagging", &[], "").error(), (405, "MethodNotAllowed"));
}

#[compio::test]
async fn test_tags_have_limits() {
    let client = client().await;
    client.send("PUT", "/bucket/a", &[], "");
    let set = |tags: &[(&str, &str)]| client.send("PUT", "/bucket/a?tagging", &[], &tagging(tags));
    let numbers: Vec<_> = (0..11).map(|number| number.to_string()).collect();
    let many: Vec<_> = numbers.iter().map(|number| (number.as_str(), "x")).collect();
    assert_eq!(set(&many[..10]).status, 200);
    let (key, value) = ("é".repeat(129), "é".repeat(257));
    assert_eq!(set(&[(&key[2..], &value[2..])]).status, 200);
    for wrong in [&many[..], &[(&key, "")], &[("a", &value)], &[("", "a")], &[("a", "1"), ("a", "2")]] {
        assert_eq!(set(wrong).error(), (400, "InvalidTag"));
    }
    for wrong in [("aws:a", "1"), ("a*", "1"), ("a", "(1)")] {
        assert_eq!(set(&[wrong]).error(), (400, "InvalidTag"), "{wrong:?}");
    }
    let wrong = "<Tagging><TagSet><Tag><Key>a</Key></Tag></TagSet></Tagging>";
    assert_eq!(client.send("PUT", "/bucket/a?tagging", &[], wrong).error(), (400, "MalformedXML"));
    for (header, code) in [("a=1&a=2", "InvalidTag"), ("a=%ff", "InvalidArgument")] {
        assert_eq!(client.send("PUT", "/bucket/b", &[("x-amz-tagging", header)], "").error(), (400, code));
    }
}

#[compio::test]
async fn test_a_copy_and_an_upload_have_tags() {
    let client = client().await;
    client.send("PUT", "/bucket/a", &[("x-amz-tagging", "a=1")], "123");
    for (directive, expected, status) in [
        (None, "a=1", 200),
        (Some("COPY"), "a=1", 200),
        (Some("REPLACE"), "b=2", 200),
        (Some("MOVE"), "", 400),
    ] {
        let mut headers = vec![("x-amz-copy-source", "/bucket/a"), ("x-amz-tagging", "b=2")];
        headers.extend(directive.map(|directive| ("x-amz-tagging-directive", directive)));
        assert_eq!(client.send("PUT", "/bucket/b", &headers, "").status, status, "{directive:?}");
        if status == 200 {
            assert_eq!(tags(&client, "/bucket/b").0, expected, "{directive:?}");
        }
    }
    let started = client.send("POST", "/bucket/c?uploads", &[("x-amz-tagging", "c=3")], "");
    let id = started.text("UploadId").expect("it has an id");
    let part = client.send("PUT", &format!("/bucket/c?uploadId={id}&partNumber=1"), &[], "1");
    let etag = part.header("etag").expect("it has an etag");
    let parts = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    assert_eq!(client.send("POST", &format!("/bucket/c?uploadId={id}"), &[], &parts).status, 200);
    assert_eq!(tags(&client, "/bucket/c").0, "c=3");
}

#[compio::test]
async fn test_the_hash_of_a_large_object() {
    let client = client().await;
    // Another thread hashes the end
    let body = "0123456789abcde".repeat(200_000);
    let hash = Md5::digest(&body);
    let (etag, sent) = (format!("\"{}\"", hex(hash)), BASE64_STANDARD.encode(hash));
    let put = client.send("PUT", "/bucket/a", &[("content-md5", &sent)], &body);
    assert_eq!((put.status, put.header("etag")), (200, Some(etag.as_str())));
    let copy = client.send("PUT", "/bucket/b", &[("x-amz-copy-source", "bucket/a")], "");
    assert!(copy.status == 200 && copy.body.contains(&hex(hash)), "{}", copy.body);
    let mut wrong = body.clone();
    wrong.replace_range(body.len() - 1.., "f");
    let answer = client.send("PUT", "/bucket/c", &[("content-md5", &sent)], &wrong);
    assert_eq!(answer.error(), (400, "BadDigest"));
    assert_eq!(client.send("GET", "/bucket/c", &[], "").error(), (404, "NoSuchKey"));
}
