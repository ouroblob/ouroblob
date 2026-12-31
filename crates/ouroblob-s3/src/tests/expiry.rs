use crate::client::Client;

async fn client() -> Client {
    let client = Client::start().await;
    assert_eq!(client.send("PUT", "/bucket", &[], "").status, 200);
    client
}

/// Sets these rules, and returns what the gateway says.
fn put(client: &Client, rules: &[&str]) -> (u16, String) {
    let rules: String = rules.iter().map(|rule| format!("<Rule>{rule}</Rule>")).collect();
    let space = "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"";
    let body = format!("<LifecycleConfiguration {space}>{rules}</LifecycleConfiguration>");
    let answer = client.send("PUT", "/bucket?lifecycle", &[], &body);
    (answer.status, answer.text("Code").unwrap_or_default().to_owned())
}

const OLD: &str = "<ID>old</ID><Prefix>logs/</Prefix><Status>Disabled</Status>\
     <Expiration><Days>3</Days></Expiration>";
const UPLOADS: &str = "<ID>uploads</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>\
     <Expiration><Days>9</Days></Expiration>\
     <AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation></AbortIncompleteMultipartUpload>";
const LARGE: &str = "<ID>large</ID><Filter><ObjectSizeGreaterThan>5</ObjectSizeGreaterThan></Filter>\
     <Status>Enabled</Status><Expiration><Days>1</Days></Expiration>";
const MANY: &str = "<ID>many</ID><Filter><And><Prefix>a&amp;</Prefix><Tag><Key>a</Key><Value>1</Value></Tag>\
     <Tag><Key>b</Key><Value></Value></Tag><ObjectSizeGreaterThan>5</ObjectSizeGreaterThan>\
     <ObjectSizeLessThan>7</ObjectSizeLessThan></And></Filter><Status>Enabled</Status>\
     <Expiration><Days>1</Days></Expiration>";

#[compio::test]
async fn test_the_rules_of_a_bucket_are_set_and_removed() {
    let client = client().await;
    let get = || client.send("GET", "/bucket?lifecycle", &[], "");
    assert_eq!(get().error(), (404, "NoSuchLifecycleConfiguration"));
    let all = [OLD, UPLOADS, LARGE, MANY];
    assert_eq!(put(&client, &all), (200, String::new()));
    let rules: String = all.iter().map(|rule| format!("<Rule>{rule}</Rule>")).collect();
    assert!(get().body.contains(&format!("{rules}</LifecycleConfiguration>")), "{}", get().body);
    // The rules for other origins are something else
    assert_eq!(client.send("DELETE", "/bucket?cors", &[], "").status, 204);
    assert_eq!(get().status, 200);
    assert_eq!(client.send("DELETE", "/bucket?lifecycle", &[], "").status, 204);
    assert_eq!(client.send("DELETE", "/bucket?lifecycle", &[], "").status, 204);
    assert_eq!(get().error(), (404, "NoSuchLifecycleConfiguration"));
}

#[compio::test]
async fn test_a_rule_can_have_no_id_and_white_space() {
    let client = client().await;
    let rule =
        "\n  <Expiration>\n    <Days>1</Days>\n  </Expiration>\n  <Filter/>\n  <Status>Enabled</Status>\n";
    assert_eq!(put(&client, &[rule, rule]), (200, String::new()));
    let found = client.send("GET", "/bucket?lifecycle", &[], "");
    assert_eq!(found.text("ID").map(str::len), Some(36));
    assert_eq!(found.body.matches("<Filter><Prefix></Prefix></Filter>").count(), 2);
    // White space in a prefix isn't left out, or the rule would delete more
    let rule =
        LARGE.replace("ObjectSizeGreaterThan>5", "Prefix> a ").replace("ObjectSizeGreaterThan", "Prefix");
    assert_eq!(put(&client, &[&rule]), (200, String::new()));
    let found = client.send("GET", "/bucket?lifecycle", &[], "").body;
    assert!(found.contains("<Prefix> a </Prefix>"), "{found}");
}

#[compio::test]
async fn test_wrong_rules_are_refused() {
    let client = client().await;
    assert_eq!(put(&client, &[OLD]), (200, String::new()));
    assert_eq!(put(&client, &[]), (400, "MalformedXML".into()));
    assert_eq!(put(&client, &[OLD, OLD]), (400, "InvalidArgument".into()));
    let days = "<Expiration><Days>1</Days></Expiration>";
    let abort = "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>";
    let tag = "<Tag><Key>a</Key><Value>1</Value></Tag>";
    let is_on = "<Prefix>a</Prefix><Status>Enabled</Status>";
    let filter = |filter: &str| format!("<Filter>{filter}</Filter><Status>Enabled</Status>");
    for (wrong, status, code) in [
        (is_on.to_owned(), 400, "InvalidRequest"),
        (format!("<Prefix>a</Prefix>{days}"), 400, "MalformedXML"),
        (format!("<Prefix>a</Prefix><Status>enabled</Status>{days}"), 400, "MalformedXML"),
        (format!("<Status>Enabled</Status>{days}"), 400, "MalformedXML"),
        (format!("{is_on}<Filter/>{days}"), 400, "MalformedXML"),
        (format!("{is_on}<Other/>{days}"), 400, "MalformedXML"),
        (format!("{is_on}<Expiration/>"), 400, "MalformedXML"),
        (format!("{is_on}<Expiration><Days>0</Days></Expiration>"), 400, "InvalidArgument"),
        (format!("{is_on}<Expiration><Days>-1</Days></Expiration>"), 400, "MalformedXML"),
        (format!("{is_on}<ID>{}</ID>{days}", "a".repeat(256)), 400, "InvalidArgument"),
        (format!("{}{days}", filter(&format!("<Prefix>a</Prefix>{tag}"))), 400, "MalformedXML"),
        (format!("{}{days}", filter(&format!("<And>{tag}{tag}</And>"))), 400, "InvalidTag"),
        (format!("{}{days}{abort}", filter(tag)), 400, "InvalidRequest"),
        (
            format!(
                "{}{days}",
                filter(
                    "<And><ObjectSizeGreaterThan>5</ObjectSizeGreaterThan><ObjectSizeLessThan>5</ObjectSizeLessThan></And>"
                )
            ),
            400,
            "InvalidRequest",
        ),
        (format!("{is_on}<Expiration><Date>2030-01-01T00:00:00Z</Date></Expiration>"), 501, "NotImplemented"),
        (
            format!(
                "{is_on}<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"
            ),
            501,
            "NotImplemented",
        ),
        (
            format!(
                "{is_on}{days}<Transition><Days>1</Days><StorageClass>GLACIER</StorageClass></Transition>"
            ),
            501,
            "NotImplemented",
        ),
        (
            format!(
                "{is_on}<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>"
            ),
            501,
            "NotImplemented",
        ),
    ] {
        assert_eq!(put(&client, &[&wrong]), (status, code.into()), "{wrong}");
    }
    assert!(client.send("GET", "/bucket?lifecycle", &[], "").body.contains(OLD), "it stays as it was");
}
