use crate::client::Client;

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
