use crate::client::Client;

#[compio::test]
async fn test_a_bucket_is_made_and_removed() {
    let client = Client::start().await;
    assert_eq!(client.send("HEAD", "/bucket", &[], "").status, 404);
    let config = "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                  <LocationConstraint>eu-west-1</LocationConstraint></CreateBucketConfiguration>";
    let answer = client.send("PUT", "/bucket", &[], config);
    assert_eq!((answer.status, answer.header("location")), (200, Some("/bucket")));
    let answer = client.send("PUT", "/", &[("host", "bucket.s3.test")], "");
    assert_eq!(answer.error(), (409, "BucketAlreadyOwnedByYou"));
    let answer = client.send("HEAD", "/bucket", &[], "");
    assert_eq!((answer.status, answer.header("x-amz-bucket-region")), (200, Some("eu-west-1")));
    assert_eq!(client.send("DELETE", "/bucket", &[], "").status, 204);
    assert_eq!(client.send("DELETE", "/bucket", &[], "").error(), (404, "NoSuchBucket"));
}

#[compio::test]
async fn test_buckets_are_listed_in_pages() {
    let client = Client::start().await;
    for name in ["bucket-1", "bucket-2", "bucket-3", "other"] {
        assert_eq!(client.send("PUT", &format!("/{name}"), &[], "").status, 200);
    }
    let all = client.send("GET", "/", &[], "");
    assert_eq!(all.body.matches("<Bucket>").count(), 4);
    assert_eq!(all.text("ContinuationToken"), None);
    let page = client.send("GET", "/?prefix=bucket&max-buckets=2", &[], "");
    assert_eq!(page.body.matches("<Bucket>").count(), 2);
    assert_eq!(page.text("ContinuationToken"), Some("bucket-2"));
    let page = client.send("GET", "/?prefix=bucket&max-buckets=2&continuation-token=bucket-2", &[], "");
    assert_eq!((page.text("Name"), page.text("ContinuationToken")), (Some("bucket-3"), None));
    assert_eq!(client.send("GET", "/?max-buckets=0", &[], "").error(), (400, "InvalidArgument"));
}

#[compio::test]
async fn test_what_a_bucket_cannot_have_is_refused() {
    let client = Client::start().await;
    let put = |headers: &[(&str, &str)], body: &str| {
        let answer = client.send("PUT", "/bucket", headers, body);
        (answer.status, answer.text("Code").unwrap_or_default().to_owned())
    };
    assert_eq!(put(&[], "<CreateBucket"), (400, "MalformedXML".into()));
    assert_eq!(put(&[("x-amz-acl", "public-read")], ""), (400, "AccessControlListNotSupported".into()));
    assert_eq!(put(&[("x-amz-bucket-object-lock-enabled", "true")], ""), (501, "NotImplemented".into()));
    assert_eq!(put(&[("content-md5", "1B2M2Y8AsgTpgAmY7PhCfg==")], "<a/>"), (400, "BadDigest".into()));
    let hash = ("x-amz-content-sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    assert_eq!(put(&[hash], "<a/>"), (400, "XAmzContentSHA256Mismatch".into()));
    let allowed = [("x-amz-acl", "private"), ("x-amz-bucket-object-lock-enabled", "false")];
    assert_eq!(put(&allowed, ""), (200, String::new()));
}

#[compio::test]
async fn test_the_region_can_be_configured() {
    let client = Client::start_with(|options| options.region = Some("here".to_owned())).await;
    client.send("PUT", "/bucket", &[], "");
    let answer = client.send("HEAD", "/bucket", &[], "");
    assert_eq!(answer.header("x-amz-bucket-region"), Some("here"));
    assert!(client.send("GET", "/bucket?location", &[], "").body.ends_with(">here</LocationConstraint>"));
}

#[compio::test]
async fn test_uploads_go_away_with_their_bucket_but_objects_do_not() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/object", &[], "");
    for name in ["a", "a", "b"] {
        assert_eq!(client.send("POST", &format!("/bucket/{name}?uploads"), &[], "").status, 200);
    }
    let uploads = || client.send("GET", "/bucket?uploads", &[], "").body.matches("<Upload>").count();
    assert_eq!(client.send("DELETE", "/bucket", &[], "").error(), (409, "BucketNotEmpty"));
    assert_eq!(uploads(), 3);
    assert_eq!(client.send("DELETE", "/bucket/object", &[], "").status, 204);
    assert_eq!(client.send("DELETE", "/bucket", &[], "").status, 204);
    client.send("PUT", "/bucket", &[], "");
    assert_eq!(uploads(), 0);
}

#[compio::test]
async fn test_making_a_bucket_again_is_fine_in_us_east_1() {
    let client = Client::start_with(|options| options.region = Some("us-east-1".to_owned())).await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/a", &[], "data");
    assert_eq!(client.send("PUT", "/bucket", &[], "").status, 200);
    assert_eq!(client.send("GET", "/bucket/a", &[], "").body, "data");
}
