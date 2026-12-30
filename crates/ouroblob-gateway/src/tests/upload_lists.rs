use crate::client::Client;

#[compio::test]
async fn test_uploads_are_listed_in_pages() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    for name in ["b", "a+", "b"] {
        client.send("POST", &format!("/bucket/{name}?uploads"), &[], "");
    }
    let mut found = Vec::new();
    let mut markers = String::new();
    loop {
        let uri = format!("/bucket?uploads&max-uploads=1&encoding-type=url{markers}");
        let page = client.send("GET", &uri, &[], "");
        assert_eq!(page.status, 200);
        found.push(page.text("Key").expect("one upload").to_owned());
        let Some(name) = page.text("NextKeyMarker") else { break };
        assert_eq!(page.text("IsTruncated"), Some("true"));
        let id = page.text("NextUploadIdMarker").expect("it has both");
        markers = format!("&key-marker={name}&upload-id-marker={id}");
    }
    assert_eq!(found, ["a%2B", "b", "b"]);
    let page = client.send("GET", "/bucket?uploads&prefix=b", &[], "");
    assert_eq!(page.body.matches("<Upload>").count(), 2);
    let page = client.send("GET", "/bucket?uploads&key-marker=a", &[], "");
    assert_eq!(page.body.matches("<Upload>").count(), 3);
    assert_eq!(client.send("GET", "/other?uploads", &[], "").error(), (404, "NoSuchBucket"));
    assert_eq!(client.send("GET", "/bucket?uploads&delimiter=/", &[], "").error(), (501, "NotImplemented"));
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
