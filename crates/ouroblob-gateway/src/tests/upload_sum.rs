use super::*;
use crate::client::Answer;
use crate::client::Client;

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
