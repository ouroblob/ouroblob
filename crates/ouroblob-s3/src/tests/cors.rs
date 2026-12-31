use crate::client::Answer;
use crate::client::Client;

async fn client() -> Client {
    let client = Client::start().await;
    assert_eq!(client.send("PUT", "/bucket", &[], "").status, 200);
    client
}

fn rules(rules: &[&str]) -> String {
    let rules: String = rules.iter().map(|rule| format!("<CORSRule>{rule}</CORSRule>")).collect();
    format!("<CORSConfiguration>{rules}</CORSConfiguration>")
}

/// Returns the origin, the methods and the headers that an answer allows.
fn allowed(answer: &Answer) -> [Option<&str>; 3] {
    ["origin", "methods", "headers"].map(|what| answer.header(&format!("access-control-allow-{what}")))
}

const GET_ANY: &str = "<AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod>";
const PUT_ONE: &str = "<ID>put</ID><AllowedOrigin>https://*.test</AllowedOrigin><AllowedOrigin>b</AllowedOrigin>\
     <AllowedMethod>PUT</AllowedMethod><AllowedMethod>HEAD</AllowedMethod><AllowedHeader>X-Amz-*</AllowedHeader>\
     <AllowedHeader>content-type</AllowedHeader><ExposeHeader>ETag</ExposeHeader><ExposeHeader>x-a</ExposeHeader>\
     <MaxAgeSeconds>60</MaxAgeSeconds>";

#[compio::test]
async fn test_the_rules_of_a_bucket_are_set_and_removed() {
    let client = client().await;
    let get = || client.send("GET", "/bucket?cors", &[], "");
    assert_eq!(get().error(), (404, "NoSuchCORSConfiguration"));
    assert_eq!(client.send("PUT", "/bucket?cors", &[], &rules(&[PUT_ONE, GET_ANY])).status, 200);
    assert!(get().body.contains(&format!("<CORSRule>{PUT_ONE}</CORSRule><CORSRule>{GET_ANY}</CORSRule>")));
    assert_eq!(client.send("DELETE", "/bucket?cors", &[], "").status, 204);
    assert_eq!(client.send("DELETE", "/bucket?cors", &[], "").status, 204);
    assert_eq!(get().error(), (404, "NoSuchCORSConfiguration"));
    assert_eq!(client.send("POST", "/bucket?cors", &[], "").error(), (405, "MethodNotAllowed"));
    assert_eq!(client.send("PUT", "/other?cors", &[], &rules(&[GET_ANY])).error(), (404, "NoSuchBucket"));
}

#[compio::test]
async fn test_wrong_rules_are_refused() {
    let client = client().await;
    let put = |body: &str| {
        let answer = client.send("PUT", "/bucket?cors", &[], body);
        (answer.status, answer.text("Code").unwrap_or_default().to_owned())
    };
    assert_eq!(put(&rules(&[GET_ANY; 100])), (200, String::new()));
    let no_method = "<AllowedOrigin>a</AllowedOrigin>";
    for wrong in [&[][..], &[no_method], &["<AllowedMethod>GET</AllowedMethod>"], &[GET_ANY; 101]] {
        assert_eq!(put(&rules(wrong)), (400, "MalformedXML".into()), "{}", wrong.len());
    }
    for wrong in [
        "<AllowedMethod>PATCH</AllowedMethod>",
        "<AllowedMethod>get</AllowedMethod>",
        "<AllowedOrigin>*.*</AllowedOrigin>",
        "<AllowedOrigin></AllowedOrigin>",
        "<AllowedHeader>*-*</AllowedHeader>",
        "<ExposeHeader>x-*</ExposeHeader>",
        &format!("<ID>{}</ID>", "a".repeat(256)),
    ] {
        // The elements of a kind come one after the other
        let rule = match wrong.starts_with("<AllowedOrigin>") {
            true => format!("{wrong}{GET_ANY}"),
            false => format!("{GET_ANY}{wrong}"),
        };
        assert_eq!(put(&rules(&[&rule])), (400, "InvalidRequest".into()), "{wrong}");
    }
    let long = format!("{GET_ANY}<AllowedHeader>{}</AllowedHeader>", "a".repeat(64 << 10));
    assert_eq!(put(&rules(&[&long])), (400, "MaxMessageLengthExceeded".into()));
    assert_eq!(client.send("GET", "/bucket?cors", &[], "").body.matches("<CORSRule>").count(), 100);
}

#[compio::test]
async fn test_a_browser_asks_before_a_request() {
    let client = client().await;
    let ask = |uri: &str, origin: &str, method: &str, headers: &str| {
        let mut all =
            vec![("host", "localhost"), ("origin", origin), ("access-control-request-method", method)];
        all.push(("access-control-request-headers", headers));
        all.retain(|(_, value)| !value.is_empty());
        client.send_unsigned("OPTIONS", uri, &all, "")
    };
    assert_eq!(ask("/bucket/a", "https://a.test", "PUT", "").error(), (403, "AccessForbidden"));
    client.send("PUT", "/bucket?cors", &[], &rules(&[PUT_ONE, GET_ANY]));

    let answer = ask("/bucket/a?x=y", "https://a.test", "PUT", "x-amz-date, Content-Type");
    assert_eq!((answer.status, answer.body.as_str()), (200, ""));
    let headers = Some("x-amz-date, content-type");
    assert_eq!(allowed(&answer), [Some("https://a.test"), Some("PUT, HEAD"), headers]);
    assert_eq!(answer.header("access-control-allow-credentials"), Some("true"));
    assert_eq!(answer.header("access-control-expose-headers"), Some("ETag, x-a"));
    assert_eq!(answer.header("access-control-max-age"), Some("60"));
    assert!(answer.header("vary").is_some_and(|vary| vary.starts_with("Origin, ")));

    let answer = ask("/bucket", "https://a.test", "GET", "");
    assert_eq!((answer.status, allowed(&answer)), (200, [Some("*"), Some("GET"), None]));
    assert_eq!(answer.header("access-control-allow-credentials"), None);
    assert_eq!(ask("/bucket/a", "b", "HEAD", "").status, 200);

    for (origin, method, headers) in [
        ("https://a.test", "PUT", "x-amz-date,range"),
        ("https://a.test", "DELETE", ""),
        ("https:/.test", "PUT", ""),
        ("https://a.test:1", "PUT", ""),
        ("b", "GET", "range"),
    ] {
        let answer = ask("/bucket/a", origin, method, headers);
        assert_eq!(answer.error(), (403, "AccessForbidden"), "{origin} {method} {headers}");
        assert_eq!(allowed(&answer), [None; 3]);
    }
    assert_eq!(ask("/bucket/a", "", "PUT", "").error(), (400, "BadRequest"));
    assert_eq!(ask("/bucket/a", "b", "", "").error(), (400, "BadRequest"));
    assert_eq!(ask("/other/a", "b", "PUT", "").error(), (404, "NoSuchBucket"));
    assert_eq!(ask("/", "b", "PUT", "").error(), (405, "MethodNotAllowed"));
}

#[compio::test]
async fn test_a_page_may_read_the_answers_that_a_rule_allows() {
    let client = client().await;
    let origin = ("origin", "https://a.test");
    client.send("PUT", "/bucket?cors", &[], &rules(&[PUT_ONE]));
    let answer = client.send("PUT", "/bucket/a", &[origin], "data");
    assert_eq!((answer.status, allowed(&answer)[0]), (200, Some("https://a.test")));
    // Also when something is wrong
    let answer = client.send("PUT", "/bucket/a", &[origin, ("if-match", "\"other\"")], "data");
    assert_eq!((answer.status, allowed(&answer)[0]), (412, Some("https://a.test")));
    // But nobody asks the store for those who aren't known
    let answer = client.send_unsigned("PUT", "/bucket/a", &[("host", "localhost"), origin], "data");
    assert_eq!((answer.status, allowed(&answer)[0]), (403, None));
    let answer = client.send("GET", "/bucket/a", &[origin], "");
    assert_eq!((answer.status, answer.body.as_str(), allowed(&answer)), (200, "data", [None; 3]));
    assert_eq!(allowed(&client.send("PUT", "/bucket/a", &[], "data")), [None; 3]);
    assert_eq!(allowed(&client.send("PUT", "/other/a", &[origin], "data")), [None; 3]);
    assert_eq!(allowed(&client.send("GET", "/", &[origin], "")), [None; 3]);
}
