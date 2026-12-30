use crate::client::Client;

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
