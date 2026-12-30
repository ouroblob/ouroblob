use crate::client::Answer;
use crate::client::Client;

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
