use ouroblob_meta::Records;

use super::*;
use crate::client::Answer;
use crate::client::Client;
use crate::memory::MemoryStore;

/// Makes a bucket, and an upload whose URI is returned.
async fn client() -> (Client, String) {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let answer = client.send("POST", "/bucket/a?uploads", &[("x-amz-meta-a", "1")], "");
    let uri = format!("/bucket/a?uploadId={}", answer.text("UploadId").expect("it is made"));
    (client, uri)
}

fn put_part(client: &Client, upload: &str, number: &str, data: &str) -> String {
    let answer = client.send("PUT", &format!("{upload}&partNumber={number}"), &[], data);
    answer.header("etag").expect("it is written").to_owned()
}

fn document(parts: &[(u32, &str)]) -> String {
    let part = |(number, etag)| format!("<Part><ETag>{etag}</ETag><PartNumber>{number}</PartNumber></Part>");
    let parts: String = parts.iter().copied().map(part).collect();
    format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>")
}

#[test]
fn test_the_etag_of_parts() {
    // What `printf 1 | md5sum` and `printf 2 | md5sum` say
    let part = |number, etag: &str| PartId { number, etag: etag.to_owned() };
    let parts = [part(1, "c4ca4238a0b923820dcc509a6f75849b"), part(5, "c81e728d9d4c2f636f067f89cc14862c")];
    assert_eq!(etag_of_parts(&parts).as_deref(), Some("62be021ce84139205cdaf464abcd82ff-2"));
    assert_eq!(etag_of_parts(&[part(1, "x")]), None);
}

#[compio::test]
async fn test_parts_become_an_object() {
    let (client, upload) = client().await;
    let first = "1".repeat(5 << 20);
    let last = put_part(&client, &upload, "7", "end");
    let first_etag = put_part(&client, &upload, "2", &first);
    put_part(&client, &upload, "9", "not wanted");
    assert_eq!(client.send("GET", "/bucket/a", &[], "").status, 404);
    let parts = document(&[(2, &first_etag), (7, &last)]);
    let wrong_size = [("x-amz-mp-object-size", "3")];
    assert_eq!(client.send("POST", &upload, &wrong_size, &parts).error(), (400, "InvalidRequest"));
    let unknown = [("x-amz-checksum-crc32", "AAAA")];
    assert_eq!(client.send("POST", &upload, &unknown, &parts).error(), (400, "InvalidRequest"));
    let answer = client.send("POST", &upload, &[("if-none-match", "*")], &parts);
    assert_eq!((answer.status, answer.text("Key")), (200, Some("a")), "{}", answer.body);
    assert_eq!(answer.text("Location"), Some("http://localhost/bucket/a"));
    let object = client.send("GET", "/bucket/a", &[], "");
    assert_eq!(object.body, first + "end");
    assert!(object.header("etag").is_some_and(|etag| etag.ends_with("-2\"")));
    assert_eq!(object.header("x-amz-meta-a"), Some("1"));
    let again = client.send("POST", &upload, &[], &parts);
    assert_eq!((again.status, again.text("ETag")), (200, answer.text("ETag")));
    let others = document(&[(7, &last)]);
    assert_eq!(client.send("POST", &upload, &[], &others).error(), (404, "NoSuchUpload"));
}

#[compio::test]
async fn test_wrong_parts() {
    let (client, upload) = client().await;
    let (one, two) = (put_part(&client, &upload, "1", "1"), put_part(&client, &upload, "2", "2"));
    for (parts, code) in [
        (document(&[]), "MalformedXML"),
        (document(&[(2, &two), (1, &one)]), "InvalidPartOrder"),
        (document(&[(1, &one), (1, &one)]), "InvalidPartOrder"),
        (document(&[(1, &two)]), "InvalidPart"),
        (document(&[(3, &one)]), "InvalidPart"),
        (document(&[(1, &one), (2, &two)]), "EntityTooSmall"),
    ] {
        assert_eq!(client.send("POST", &upload, &[], &parts).error(), (400, code), "{parts}");
    }
    for number in ["", "0", "10001", "x"] {
        let answer = client.send("PUT", &format!("{upload}&partNumber={number}"), &[], "");
        assert_eq!(answer.error(), (400, "InvalidArgument"), "{number}");
    }
    let complete = client.send("POST", &upload, &[], &document(&[(1, &one)]));
    assert_eq!(complete.status, 200, "the last part may be small");
}

#[compio::test]
async fn test_an_upload_is_given_up() {
    let (client, upload) = client().await;
    assert_eq!(client.send("DELETE", &upload, &[], "").status, 204);
    assert_eq!(client.send("DELETE", &upload, &[], "").error(), (404, "NoSuchUpload"));
    let answer = client.send("PUT", &format!("{upload}&partNumber=1"), &[], "1");
    assert_eq!(answer.error(), (404, "NoSuchUpload"));
    assert_eq!(client.send("DELETE", "/bucket", &[], "").status, 204);
}

#[compio::test]
async fn test_an_upload_is_completed_by_two_at_once() {
    let store = ouroblob_meta::MemoryStore::new();
    let open = async move || {
        let meta = store.connect();
        Ok(ouroblob::objects::Client::new(ouroblob_catalog::MemoryCatalog::new(meta.clone()), meta, ""))
    };
    // Each request can come to another thread
    let client = Client::start_on(open, |options| options.threads = std::num::NonZeroUsize::new(4)).await;
    client.send("PUT", "/bucket", &[], "");
    for round in 0..50 {
        let answer = client.send("POST", &format!("/bucket/{round}?uploads"), &[], "");
        let id = answer.text("UploadId").expect("it is made");
        let upload = format!("/bucket/{round}?uploadId={id}");
        let parts = document(&[(1, &put_part(&client, &upload, "1", ""))]);
        let complete = || client.send("POST", &upload, &[], &parts);
        let answers = std::thread::scope(|scope| {
            [scope.spawn(complete), scope.spawn(complete)].map(|answer| answer.join().expect("answers"))
        });
        for answer in answers {
            assert_eq!(answer.status, 200, "{round}: {}", answer.body);
        }
    }
}

/// The one that is done deletes the object, while the other one may still be at it.
#[compio::test]
async fn test_an_object_that_was_deleted_is_not_completed_again() {
    let store = ouroblob_meta::MemoryStore::new();
    let open = async move || {
        let meta = store.connect();
        Ok(ouroblob::objects::Client::new(ouroblob_catalog::MemoryCatalog::new(meta.clone()), meta, ""))
    };
    // Each request can come to another thread
    let client = Client::start_on(open, |options| options.threads = std::num::NonZeroUsize::new(4)).await;
    client.send("PUT", "/bucket", &[], "");
    for round in 0..50 {
        let object = format!("/bucket/{round}");
        let answer = client.send("POST", &format!("{object}?uploads"), &[], "");
        let upload = format!("{object}?uploadId={}", answer.text("UploadId").expect("it is made"));
        let parts = document(&[(1, &put_part(&client, &upload, "1", ""))]);
        let complete = || client.send("POST", &upload, &[], &parts);
        let late = std::thread::scope(|scope| {
            let late = scope.spawn(complete);
            assert_eq!(complete().status, 200, "{round}");
            assert_eq!(client.send("DELETE", &object, &[], "").status, 204, "{round}");
            late.join().expect("answers")
        });
        assert!(late.status == 200 || late.error() == (404, "NoSuchUpload"), "{round}: {}", late.body);
        assert_eq!(client.send("HEAD", &object, &[], "").status, 404, "{round}");
        assert_eq!(complete().error(), (404, "NoSuchUpload"), "{round}");
        assert_eq!(client.send("HEAD", &object, &[], "").status, 404, "{round}");
    }
}

/// Uploads the parts `1111…` and `2` with checksums, and completes the upload.
async fn upload(algorithm: Algorithm, headers: &[(&str, &str)], change: impl Fn(String) -> String) -> Answer {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let answer = client.send("POST", "/bucket/a?uploads", &[], "");
    let uri = format!("/bucket/a?uploadId={}", answer.text("UploadId").expect("it is made"));
    let mut parts = String::new();
    for (number, data) in [(1, "1".repeat(5 << 20)), (2, "2".to_owned())] {
        let mut checksum = Checksum::new(algorithm, None);
        checksum.update(data.as_bytes());
        let sum = checksum.finish().value;
        let header = algorithm.header();
        let answer = client.send("PUT", &format!("{uri}&partNumber={number}"), &[(&header, &sum)], &data);
        let etag = answer.header("etag").expect("it is written");
        let element = format!("Checksum{}", algorithm.name());
        parts += &format!(
            "<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag><{element}>{sum}</{element}></Part>"
        );
    }
    let body = change(format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>"));
    let answer = client.send("POST", &uri, headers, &body);
    if answer.status == 200 {
        let object = client.send("HEAD", "/bucket/a", &[("x-amz-checksum-mode", "ENABLED")], "");
        let name = format!("Checksum{}", algorithm.name());
        assert_eq!(object.header(&algorithm.header()), answer.text(&name));
        assert_eq!(object.header("x-amz-checksum-type"), answer.text("ChecksumType"));
    }
    answer
}

#[compio::test]
async fn test_a_crc_is_of_the_whole_object() {
    let mut whole = Checksum::new(Algorithm::Crc32, None);
    whole.update("1".repeat(5 << 20).as_bytes());
    whole.update(b"2");
    let whole = whole.finish().value;
    let answer = upload(Algorithm::Crc32, &[("x-amz-checksum-crc32", &whole)], |body| body).await;
    assert_eq!(answer.text("ChecksumCRC32"), Some(whole.as_str()), "{}", answer.body);
    assert_eq!(answer.text("ChecksumType"), Some("FULL_OBJECT"));
}

#[compio::test]
async fn test_others_are_of_the_checksums_of_the_parts() {
    let answer = upload(Algorithm::Sha256, &[], |body| body).await;
    assert!(answer.text("ChecksumSHA256").is_some_and(|sum| sum.ends_with("=-2")), "{}", answer.body);
    let composite = [("x-amz-checksum-type", "COMPOSITE")];
    let answer = upload(Algorithm::Crc32c, &composite, |body| body).await;
    assert_eq!(answer.text("ChecksumType"), Some("COMPOSITE"));
}

#[compio::test]
async fn test_wrong_checksums_are_refused() {
    let wrong = [("x-amz-checksum-crc32", "AAAAAA==")];
    assert_eq!(upload(Algorithm::Crc32, &wrong, |body| body).await.error(), (400, "BadDigest"));
    assert_eq!(upload(Algorithm::Sha1, &wrong, |body| body).await.error(), (400, "InvalidRequest"));
    let whole = [("x-amz-checksum-type", "FULL_OBJECT")];
    assert_eq!(upload(Algorithm::Sha1, &whole, |body| body).await.error(), (400, "InvalidRequest"));
    let change = |body: String| body.replacen("<ChecksumCRC32>", "<ChecksumCRC32>A", 1);
    assert_eq!(upload(Algorithm::Crc32, &[], change).await.error(), (400, "InvalidPart"));
}

#[compio::test]
async fn test_parts_are_listed_in_pages() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let answer = client.send("POST", "/bucket/a?uploads", &[], "");
    let upload = format!("/bucket/a?uploadId={}", answer.text("UploadId").expect("it is made"));
    for number in [3, 1, 2] {
        let sum = [("x-amz-checksum-crc32", "rfPzYw==")];
        let part = client.send("PUT", &format!("{upload}&partNumber={number}"), &sum, "data");
        assert_eq!(part.status, 200, "{}", part.body);
    }
    let page = client.send("GET", &format!("{upload}&max-parts=2"), &[], "");
    assert_eq!(page.body.matches("<Part>").count(), 2);
    let sums = (page.text("ChecksumAlgorithm"), page.text("ChecksumCRC32"));
    assert_eq!(sums, (Some("CRC32"), Some("rfPzYw==")));
    assert_eq!((page.text("Size"), page.text("NextPartNumberMarker")), (Some("4"), Some("2")));
    let page = client.send("GET", &format!("{upload}&part-number-marker=2"), &[], "");
    assert_eq!((page.text("PartNumber"), page.text("IsTruncated")), (Some("3"), Some("false")));
    assert_eq!(client.send("GET", "/bucket/a?uploadId=x", &[], "").error(), (404, "NoSuchUpload"));
}

#[compio::test]
async fn test_an_upload_is_only_unknown_if_the_store_says_so() {
    let store = MemoryStore::new();
    let opened = store.clone();
    let client = Client::start_on(async move || Ok(opened.clone()), |_| {}).await;
    client.send("PUT", "/bucket", &[], "");
    let created = client.send("POST", "/bucket/a?uploads", &[], "");
    let upload = format!("/bucket/a?uploadId={}", created.text("UploadId").expect("it is made"));
    let parts = document(&[(1, &put_part(&client, &upload, "1", "1"))]);
    let complete = || client.send("POST", &upload, &[], &parts);
    assert_eq!(complete().status, 200);

    // The client hasn't heard that, and asks again. The upload is gone, and whether the object
    // is there can't be found out
    store.set_head_error(Some(|| StoreError::Unavailable("away".into())));
    assert_eq!(complete().error(), (503, "ServiceUnavailable"));
    store.set_head_error(Some(|| StoreError::Other("damaged".into())));
    assert_eq!(complete().error(), (500, "InternalError"));
    for gone in [|| StoreError::NoObject, || StoreError::NoBucket] {
        store.set_head_error(Some(gone));
        assert_eq!(complete().error(), (404, "NoSuchUpload"));
    }
    store.set_head_error(None);
    assert_eq!(complete().status, 200);
}

#[compio::test]
async fn test_what_only_a_newer_version_can_read_is_not_missing() {
    let records = ouroblob_meta::MemoryStore::new();
    let opened = records.clone();
    let open = async move || {
        let meta = opened.connect();
        Ok(ouroblob::objects::Client::new(ouroblob_catalog::MemoryCatalog::new(meta.clone()), meta, ""))
    };
    let client = Client::start_on(open, |_| {}).await;
    client.send("PUT", "/bucket", &[], "");
    let created = client.send("POST", "/bucket/a?uploads", &[], "");
    let upload = format!("/bucket/a?uploadId={}", created.text("UploadId").expect("it is made"));
    let parts = document(&[(1, &put_part(&client, &upload, "1", ""))]);
    assert_eq!(client.send("PUT", "/bucket/a", &[], "").status, 200);
    // Gives the records that start with it the format 100, as if a newer gateway had written them
    let meta = records.connect();
    let make_newer = async |start: &str| {
        let found = meta.record_scan(start, &format!("{start}~"), 10).await.expect("the store works");
        assert_eq!(found.len(), 1);
        for record in found {
            let value = [&*record.value, b"\xa0\x06\x64"].concat();
            let put = meta.record_put(&record.key, value, Some(record.version)).await;
            put.expect("the store works").expect("nobody else writes it");
        }
    };

    make_newer("object:").await;
    assert_eq!(client.send("HEAD", "/bucket/a", &[], "").status, 500);
    for (method, uri, body) in [
        ("GET", "/bucket/a", ""),
        ("GET", "/bucket", ""),
        ("GET", "/bucket?list-type=2", ""),
        ("PUT", "/bucket/a", ""),
        ("DELETE", "/bucket/a", ""),
        ("POST", &upload, &parts),
    ] {
        assert_eq!(client.send(method, uri, &[], body).error(), (500, "InternalError"), "{method} {uri}");
    }
    make_newer("upload:").await;
    assert_eq!(client.send("POST", &upload, &[], &parts).error(), (500, "InternalError"));
    assert_eq!(client.send("GET", "/bucket?uploads", &[], "").error(), (500, "InternalError"));
    make_newer("bucket:").await;
    for uri in ["/", "/bucket", "/bucket/other"] {
        assert_eq!(client.send("GET", uri, &[], "").error(), (500, "InternalError"), "{uri}");
    }
}
