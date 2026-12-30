use crate::client::Client;

#[compio::test]
async fn test_settings_of_an_object_are_not_its_data() {
    let client = Client::start().await;
    client.send("PUT", "/bucket", &[], "");
    client.send("PUT", "/bucket/a", &[], "data");
    let tags = client.send("GET", "/bucket/a?tagging", &[], "");
    assert_eq!((tags.status, tags.text("TagSet")), (200, Some("")));
    let acl = client.send("GET", "/bucket/a?acl", &[], "");
    assert_eq!(acl.text("Permission"), Some("FULL_CONTROL"));
    let wanted = [("x-amz-object-attributes", "ETag, ObjectSize,Checksum")];
    let attributes = client.send("GET", "/bucket/a?attributes", &wanted, "");
    assert_eq!((attributes.text("ObjectSize"), attributes.text("StorageClass")), (Some("4"), None));
    assert_eq!(client.send("GET", "/bucket/a?retention", &[], "").error(), (400, "InvalidRequest"));
    assert_eq!(client.send("GET", "/bucket/a?torrent", &[], "").error(), (501, "NotImplemented"));
    assert_eq!(client.send("GET", "/bucket/b?tagging", &[], "").error(), (404, "NoSuchKey"));
}
