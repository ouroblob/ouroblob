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
