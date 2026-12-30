use crate::client::Client;

async fn client() -> Client {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/source", &[("x-amz-meta-a", "1")], "123456789");
    client
}

#[compio::test]
async fn test_a_url_copies_an_object() {
    let client = client().await;
    client.send("PUT", "/bucket/b", &[], "old");
    let answer =
        client.send_presigned("PUT", "/bucket/b?x-amz-copy-source=bucket%2Fsource&x-id=CopyObject", &[], "");
    assert_eq!((answer.status, answer.text("ETag").is_some()), (200, true), "{}", answer.body);
    assert_eq!(client.send("GET", "/bucket/b", &[], "").body, "123456789");
}

#[compio::test]
async fn test_a_url_stores_what_it_says() {
    let client = client().await;
    let uri = "/bucket/b?x-amz-meta-name=%C3%A9%20b&X-Amz-Meta-Other=2&x-amz-storage-class=STANDARD\
               &x-amz-checksum-crc32=y%2FQ5Jg%3D%3D&x-amz-sdk-checksum-algorithm=CRC32";
    assert_eq!(client.send_presigned("PUT", uri, &[], "123456789").status, 200);
    assert_eq!(client.send_presigned("PUT", uri, &[], "12345678").error(), (400, "BadDigest"));
    let object = client.send_presigned("GET", "/bucket/b?x-amz-checksum-mode=ENABLED", &[], "");
    assert_eq!(object.header("x-amz-meta-name"), Some("é b"));
    assert_eq!(object.header("x-amz-meta-other"), Some("2"));
    assert_eq!(object.header("x-amz-checksum-crc32"), Some("y/Q5Jg=="));
}

#[compio::test]
async fn test_a_url_is_refused_if_it_asks_for_too_much() {
    let client = client().await;
    for (query, error) in [
        ("x-amz-storage-class=GLACIER", (400, "InvalidStorageClass")),
        ("x-amz-acl=public-read", (400, "AccessControlListNotSupported")),
        ("x-amz-tagging=a%3Db", (501, "NotImplemented")),
        ("x-amz-server-side-encryption=aws%3Akms", (501, "NotImplemented")),
        ("x-amz-something-new=1", (501, "NotImplemented")),
        ("x-amz-meta-a=1&X-Amz-Meta-A=2", (400, "InvalidArgument")),
        ("x-amz-meta-a=1%0A", (400, "InvalidArgument")),
    ] {
        for uri in [format!("/bucket/b?{query}"), format!("/bucket/b?{query}&uploadId=x&partNumber=1")] {
            assert_eq!(client.send_presigned("PUT", &uri, &[], "1").error(), error, "{uri}");
        }
    }
    assert_eq!(client.send("HEAD", "/bucket/b", &[], "").status, 404);
}

#[compio::test]
async fn test_a_header_and_the_url_must_say_the_same() {
    let client = client().await;
    let put = |value| {
        client.send_presigned("PUT", "/bucket/b?x-amz-meta-a=1", &[("x-amz-meta-a", value)], "").status
    };
    assert_eq!((put("1"), put("2")), (200, 400));
}

#[compio::test]
async fn test_only_a_presigned_url_has_headers() {
    let client = client().await;
    let answer = client.send("PUT", "/bucket/b?x-amz-copy-source=bucket%2Fsource", &[], "");
    assert_eq!(answer.error(), (400, "InvalidArgument"));
    assert_eq!(client.send("HEAD", "/bucket/b", &[], "").status, 404);
}
