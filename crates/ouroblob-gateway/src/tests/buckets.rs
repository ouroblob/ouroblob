use crate::client::Answer;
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

#[compio::test]
async fn test_what_is_not_configured() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let get = |setting: &str| client.send("GET", &format!("/bucket?{setting}"), &[], "");
    assert_eq!((get("versioning").status, get("versioning").text("Status")), (200, None));
    assert!(get("location").body.ends_with(">eu-west-1</LocationConstraint>"));
    assert_eq!(get("acl").text("Permission"), Some("FULL_CONTROL"));
    assert_eq!(get("acl").body.matches("<DisplayName>ouroblob<").count(), 2);
    assert_eq!(get("ownershipControls").text("ObjectOwnership"), Some("BucketOwnerEnforced"));
    for (setting, code) in [
        ("cors", "NoSuchCORSConfiguration"),
        ("encryption", "ServerSideEncryptionConfigurationNotFoundError"),
        ("lifecycle", "NoSuchLifecycleConfiguration"),
        ("object-lock", "ObjectLockConfigurationNotFoundError"),
        ("policy", "NoSuchBucketPolicy"),
        ("tagging", "NoSuchTagSet"),
    ] {
        assert_eq!(get(setting).error(), (404, code));
    }
    assert_eq!(get("metrics").error(), (501, "NotImplemented"));
    assert_eq!(client.send("GET", "/other?versioning", &[], "").error(), (404, "NoSuchBucket"));
}

#[compio::test]
async fn test_a_setting_is_never_taken_for_the_bucket() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    assert_eq!(client.send("DELETE", "/bucket?policy", &[], "").status, 204);
    for (method, query) in [("PUT", "policy"), ("DELETE", "versioning"), ("DELETE", "newThing")] {
        let answer = client.send(method, &format!("/bucket?{query}"), &[], "");
        assert_eq!(answer.error(), (501, "NotImplemented"), "{method} {query}");
    }
    assert_eq!(client.send("HEAD", "/bucket", &[], "").status, 200);
}

#[compio::test]
async fn test_only_a_private_access_control_list_can_be_set() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/a", &[], "data");
    for uri in ["/bucket?acl", "/bucket/a?acl"] {
        assert_eq!(client.send("PUT", uri, &[("x-amz-acl", "private")], "").status, 200);
        let public = client.send("PUT", uri, &[("x-amz-acl", "public-read")], "");
        assert_eq!(public.error(), (400, "AccessControlListNotSupported"));
        let document = client.send("PUT", uri, &[], "<AccessControlPolicy/>");
        assert_eq!(document.error(), (400, "AccessControlListNotSupported"));
    }
    let answer = client.send("PUT", "/bucket/b?acl", &[("x-amz-acl", "private")], "");
    assert_eq!(answer.error(), (404, "NoSuchKey"));
    assert_eq!(client.send("GET", "/bucket/a", &[], "").body, "data");
}

async fn client(names: &[&str]) -> Client {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    for name in names {
        assert_eq!(client.send("PUT", &format!("/bucket/{name}"), &[], "1").status, 200);
    }
    client
}

/// Returns the texts of all elements with that name.
fn texts(answer: &Answer, element: &str) -> Vec<String> {
    let start = format!("<{element}>");
    let parts = answer.body.split(&start).skip(1);
    parts.map(|part| part.split('<').next().unwrap_or_default().to_owned()).collect()
}

#[compio::test]
async fn test_the_new_list_goes_on_after_a_token() {
    let client = client(&["a", "b/1", "b/2", "c"]).await;
    let mut token = String::new();
    let mut found = Vec::new();
    loop {
        let uri = format!("/bucket?list-type=2&delimiter=%2F&max-keys=1{token}");
        let page = client.send("GET", &uri, &[], "");
        assert_eq!((page.status, page.text("KeyCount")), (200, Some("1")));
        found.extend(texts(&page, "Key"));
        found.extend(texts(&page, "CommonPrefixes><Prefix"));
        let Some(next) = page.text("NextContinuationToken") else {
            assert_eq!(page.text("IsTruncated"), Some("false"));
            break;
        };
        assert_eq!(page.text("IsTruncated"), Some("true"));
        token = format!("&continuation-token={}", crate::encoding::encode_query(next));
    }
    assert_eq!(found, ["a", "b/", "c"]);
    let page = client.send("GET", "/bucket?list-type=2&start-after=b/1", &[], "");
    assert_eq!(texts(&page, "Key"), ["b/2", "c"]);
    assert_eq!(page.text("Owner"), None);
}

#[compio::test]
async fn test_the_old_list_goes_on_after_a_marker() {
    let client = client(&["a", "b", "c"]).await;
    let page = client.send("GET", "/bucket?max-keys=2", &[], "");
    assert_eq!((page.text("NextMarker"), page.text("IsTruncated")), (Some("b"), Some("true")));
    assert!(page.text("Owner").is_some());
    let page = client.send("GET", "/bucket/?marker=b", &[], "");
    assert_eq!((texts(&page, "Key"), page.text("Marker")), (vec!["c".to_owned()], Some("b")));
}

#[compio::test]
async fn test_names_can_be_encoded() {
    let client = client(&["a%20%2B%0A%C3%A9/1"]).await;
    let plain = client.send("GET", "/bucket", &[], "");
    assert_eq!(texts(&plain, "Key"), ["a +&#xa;é/1"]);
    let encoded = client.send("GET", "/bucket?encoding-type=url&prefix=a%20&delimiter=/", &[], "");
    assert_eq!(encoded.text("EncodingType"), Some("url"));
    assert_eq!(texts(&encoded, "Prefix"), ["a%20", "a%20%2B%0A%C3%A9/"]);
}

#[compio::test]
async fn test_odd_lists() {
    let client = client(&["a"]).await;
    let empty = client.send("GET", "/bucket?max-keys=0", &[], "");
    assert_eq!((empty.text("IsTruncated"), empty.text("Key")), (Some("false"), None));
    let many = client.send("GET", "/bucket?max-keys=5000", &[], "");
    assert_eq!(many.text("MaxKeys"), Some("1000"));
    for query in ["max-keys=-1", "max-keys=x", "encoding-type=x", "list-type=2&continuation-token=x"] {
        let answer = client.send("GET", &format!("/bucket?{query}"), &[], "");
        assert_eq!(answer.error(), (400, "InvalidArgument"), "{query}");
    }
    for query in ["", "?max-keys=0"] {
        assert_eq!(client.send("GET", &format!("/other{query}"), &[], "").error(), (404, "NoSuchBucket"));
    }
}

#[compio::test]
async fn test_each_object_has_one_version() {
    let client = client(&["a", "b/1"]).await;
    let page = client.send("GET", "/bucket?versions&max-keys=1&delimiter=/", &[], "");
    assert_eq!((page.text("Key"), page.text("VersionId")), (Some("a"), Some("null")));
    assert_eq!((page.text("NextKeyMarker"), page.text("NextVersionIdMarker")), (Some("a"), Some("null")));
    let page =
        client.send("GET", "/bucket?versions&delimiter=/&key-marker=a&version-id-marker=null", &[], "");
    assert_eq!((texts(&page, "CommonPrefixes><Prefix"), page.text("Key")), (vec!["b/".to_owned()], None));
}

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

#[compio::test]
async fn test_many_objects_are_deleted() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    for name in ["a%26", "%20b%20", "c%01", "kept"] {
        assert_eq!(client.send("PUT", &format!("/bucket/{name}"), &[], "").status, 200);
    }
    let delete = |objects: &str| {
        let xmlns = "http://s3.amazonaws.com/doc/2006-03-01/";
        client.send("POST", "/bucket?delete", &[], &format!("<Delete xmlns=\"{xmlns}\">{objects}</Delete>"))
    };
    let answer = delete(
        "<Object><Key>a&amp;</Key></Object><Object><Key> b </Key></Object><Object><Key>c&#x1;</Key></Object>\
         <Object><Key>none</Key></Object><Object><Key>kept</Key><ETag>a</ETag></Object>\
         <Object><Key>kept</Key><Size>1</Size></Object>",
    );
    assert_eq!(answer.body.matches("<Deleted>").count(), 4, "{}", answer.body);
    for code in ["PreconditionFailed", "NotImplemented"] {
        let error = format!("<Error><Key>kept</Key><Code>{code}</Code>");
        assert!(answer.body.contains(&error), "{}", answer.body);
    }
    let list = client.send("GET", "/bucket", &[], "");
    assert_eq!(list.body.matches("<Key>").count(), 1, "{}", list.body);
    let quiet = delete("<Quiet>true</Quiet><Object><Key>kept</Key></Object>");
    assert_eq!((quiet.status, quiet.text("Deleted")), (200, None));
    assert_eq!(client.send("HEAD", "/bucket/kept", &[], "").status, 404);
}

#[compio::test]
async fn test_wrong_deletes() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    let many = format!("<Delete>{}</Delete>", "<Object><Key>a</Key></Object>".repeat(1001));
    for body in [
        "",
        "<Delete></Delete>",
        "<Delete><Object></Object></Delete>",
        "<Delete><Object><Key></Key></Object></Delete>",
        &many,
    ] {
        assert_eq!(client.send("POST", "/bucket?delete", &[], body).error(), (400, "MalformedXML"), "{body}");
    }
    let body = "<Delete><Object><Key>a</Key></Object></Delete>";
    assert_eq!(client.send("POST", "/other?delete", &[], body).error(), (404, "NoSuchBucket"));
    assert_eq!(client.send("POST", "/bucket", &[], body).error(), (405, "MethodNotAllowed"));
}
