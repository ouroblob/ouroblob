use crate::client::Client;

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
