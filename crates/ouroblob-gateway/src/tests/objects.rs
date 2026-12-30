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
    assert_eq!(client.send("PUT", "/bucket/a?tagging", &[], "123").error(), (501, "NotImplemented"));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").error(), (404, "NoSuchKey"));
    assert_eq!(client.send("PUT", "/other/a", &[], "").error(), (404, "NoSuchBucket"));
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
    assert_eq!(delete("/bucket/a?tagging", &[]), 501);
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
