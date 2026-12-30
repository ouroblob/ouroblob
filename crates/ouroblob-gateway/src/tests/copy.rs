use super::*;
use crate::client::Client;

async fn client() -> Client {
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
    let client = client().await;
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
    let client = client().await;
    let source = ("x-amz-copy-source", "bucket/a%20%2B");
    let answer = client.send("PUT", "/bucket/a%20%2B", &[source], "");
    assert_eq!(answer.error(), (400, "InvalidRequest"));
    let headers = [source, ("x-amz-metadata-directive", "REPLACE")];
    assert_eq!(client.send("PUT", "/bucket/a%20%2B", &headers, "").status, 200);
    assert_eq!(client.send("GET", "/bucket/a%20%2B", &[], "").body, "0123456789");
}

#[compio::test]
async fn test_a_part_is_copied_from_a_range() {
    let client = client().await;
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
    let client = client().await;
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
