use hyper::header::HeaderName;
use hyper::header::HeaderValue;

use super::*;
use crate::client::Client;

const TIME: &str = "20130524T000000Z";
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
// From the examples in the documentation of S3
const HEADER: &str = "AWS4-HMAC-SHA256 \
    Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
    SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
    Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
const QUERY: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
    &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
    &X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\
    &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";

fn headers(authorization: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let mut add = |name, value: &str| {
        headers.insert(HeaderName::from_static(name), HeaderValue::from_str(value).expect("a value"))
    };
    add("host", "examplebucket.s3.amazonaws.com");
    if let Some(authorization) = authorization {
        add("range", "bytes=0-9");
        add("x-amz-content-sha256", EMPTY);
        add("x-amz-date", TIME);
        add("authorization", authorization);
    }
    headers
}

/// Checks a request that is sent some seconds after it was signed.
fn check(query: &str, headers: &HeaderMap, later: i64) -> Result<Access, Code> {
    let keys = Keys::new(vec![AccessKey {
        access_key: "AKIAIOSFODNN7EXAMPLE".into(),
        secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
    }]);
    let time = parse_basic(TIME).expect("a time");
    let shift = Duration::from_secs(later.unsigned_abs());
    let now = if later < 0 { time - shift } else { time + shift };
    let query = Query::parse(query).expect("a query");
    keys.check(&Method::GET, "/test.txt", &query, headers, now).map_err(|error| error.code)
}

#[test]
fn test_a_signed_request() {
    let headers = headers(Some(HEADER));
    let access = check("", &headers, 0).expect("it is right");
    assert_eq!(access.region, "us-east-1");
    assert!(matches!(access.content, Content::Hash(_)));
    check("", &headers, 899).expect("not too late");
    check("", &headers, -899).expect("not too early");
    for later in [901, -901] {
        assert_eq!(check("", &headers, later).err(), Some(Code::RequestTimeTooSkewed));
    }
    assert_eq!(check("a", &headers, 0).err(), Some(Code::SignatureDoesNotMatch));
}

#[test]
fn test_a_presigned_url() {
    let access = check(QUERY, &headers(None), 86_400).expect("it is right");
    assert!(matches!(access.content, Content::Unsigned));
    for (later, query, code) in [
        (86_401, QUERY.to_owned(), Code::AccessDenied),
        (-901, QUERY.to_owned(), Code::AccessDenied),
        (0, QUERY.replace("86400", "86401"), Code::SignatureDoesNotMatch),
        (0, QUERY.replace("86400", "604801"), Code::AuthorizationQueryParametersError),
        (0, QUERY.replace("86400", "0"), Code::AuthorizationQueryParametersError),
        (0, QUERY.replace("X-Amz-Date", "Date"), Code::AuthorizationQueryParametersError),
        (0, format!("{QUERY}&versionId=1"), Code::SignatureDoesNotMatch),
    ] {
        assert_eq!(check(&query, &headers(None), later).err(), Some(code), "{later} {query}");
    }
}

#[test]
fn test_wrong_headers() {
    let change = |from, to| check("", &headers(Some(&HEADER.replace(from, to))), 0).err();
    assert_eq!(change("AWS4-HMAC-SHA256 ", "AWS "), Some(Code::InvalidRequest));
    assert_eq!(change("EXAMPLE/", "OTHER/"), Some(Code::InvalidAccessKeyId));
    assert_eq!(change("/s3/", "/ec2/"), Some(Code::AuthorizationHeaderMalformed));
    assert_eq!(change("Signature=", "Sign="), Some(Code::AuthorizationHeaderMalformed));
    assert_eq!(change("/20130524/", "/20130525/"), Some(Code::AccessDenied));
    assert_eq!(change("us-east-1", "eu-west-1"), Some(Code::SignatureDoesNotMatch));
    assert_eq!(change("host;", ""), Some(Code::AccessDenied));
    assert_eq!(change("bdb41", "bdb42"), Some(Code::SignatureDoesNotMatch));
}

#[test]
fn test_what_is_not_signed_is_refused() {
    assert_eq!(check("", &headers(None), 0).err(), Some(Code::AccessDenied));
    assert_eq!(check(QUERY, &headers(Some(HEADER)), 0).err(), Some(Code::InvalidArgument));
    let version_2 = "AWSAccessKeyId=key&Signature=a&Expires=1";
    assert_eq!(check(version_2, &headers(None), 0).err(), Some(Code::InvalidRequest));
    let mut added = headers(Some(HEADER));
    added.insert("x-amz-meta-a", HeaderValue::from_static("1"));
    assert_eq!(check("", &added, 0).err(), Some(Code::AccessDenied));
    let mut missing = headers(Some(HEADER));
    missing.remove("x-amz-content-sha256");
    assert_eq!(check("", &missing, 0).err(), Some(Code::InvalidRequest));
}

// The examples in the documentation of S3, all with these
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

fn check_example(
    method: Method,
    path: &str,
    query: &str,
    headers: &[(&'static str, &str)],
    content: &str,
    signature: &str,
) {
    let query = Query::parse(query).expect("it is right");
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.append(HeaderName::from_static(name), value.parse().expect("a value"));
    }
    let names: Vec<_> = headers.iter().map(|(name, _)| *name).collect();
    let hash = hash_request(&method, path, &query, &map, &names, content);
    let signer = Signer::new(SECRET, TIME, "us-east-1");
    assert_eq!(signer.sign(ALGORITHM, &hash), signature);
    assert!(signer.verify(ALGORITHM, &hash, signature));
    assert!(!signer.verify(ALGORITHM, &hash, &signature.replace('a', "b")));
    assert!(!signer.verify(ALGORITHM, &hash, ""));
}

#[test]
fn test_get_with_a_range() {
    let headers = [
        ("host", "examplebucket.s3.amazonaws.com"),
        ("range", "bytes=0-9"),
        ("x-amz-content-sha256", EMPTY),
        ("x-amz-date", TIME),
    ];
    let signature = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
    check_example(Method::GET, "/test.txt", "", &headers, EMPTY, signature);
}

#[test]
fn test_put_of_a_name_that_is_encoded() {
    let content = "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072";
    let headers = [
        ("date", "Fri, 24 May 2013 00:00:00 GMT"),
        ("host", "examplebucket.s3.amazonaws.com"),
        ("x-amz-content-sha256", content),
        ("x-amz-date", TIME),
        ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
    ];
    let signature = "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd";
    check_example(Method::PUT, "/test$file.text", "", &headers, content, signature);
}

#[test]
fn test_queries_are_sorted_and_may_have_no_value() {
    let headers =
        [("host", "examplebucket.s3.amazonaws.com"), ("x-amz-content-sha256", EMPTY), ("x-amz-date", TIME)];
    let signature = "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543";
    check_example(Method::GET, "/", "lifecycle", &headers, EMPTY, signature);
    let signature = "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7";
    check_example(Method::GET, "/", "prefix=J&max-keys=2", &headers, EMPTY, signature);
}

#[test]
fn test_presigned_url() {
    let query = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
                 &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
                 &X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\
                 &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    let headers = [("host", "examplebucket.s3.amazonaws.com")];
    let signature = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    check_example(Method::GET, "/test.txt", query, &headers, "UNSIGNED-PAYLOAD", signature);
}

#[test]
fn test_spaces_and_repeated_headers() {
    assert_eq!(without_extra_spaces(b"  a   b c "), b"a b c");
    let mut headers = HeaderMap::new();
    headers.append("x-amz-meta-a", "1".parse().expect("a value"));
    headers.append("x-amz-meta-a", " 2  3".parse().expect("a value"));
    let hash = |headers: &HeaderMap| {
        hash_request(&Method::GET, "/", &Query::default(), headers, &["x-amz-meta-a"], EMPTY)
    };
    let mut joined = HeaderMap::new();
    joined.append("x-amz-meta-a", "1,2 3".parse().expect("a value"));
    assert_eq!(hash(&headers), hash(&joined));
}

const SEED: &str = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9";

fn signer() -> ChunkSigner {
    ChunkSigner::new(Signer::new(SECRET, "20130524T000000Z", "us-east-1"), SEED)
}

#[test]
fn test_each_chunk_covers_the_one_before() {
    let hash = |length| Sha256::new_with_prefix(vec![b'a'; length]);
    let mut signer = signer();
    let signatures = [
        (65536, "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"),
        (1024, "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"),
        (0, "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"),
    ];
    for (length, signature) in signatures {
        assert!(signer.verify_chunk(hash(length), signature), "{length}");
    }
    let (length, signature) = signatures[1];
    assert!(!self::signer().verify_chunk(hash(length), signature));
}

#[test]
fn test_what_the_header_can_say() {
    let parse = |text| Content::parse(text, signer());
    assert!(matches!(parse("UNSIGNED-PAYLOAD"), Ok(Content::Unsigned)));
    let unsigned = parse("STREAMING-UNSIGNED-PAYLOAD-TRAILER");
    assert!(matches!(unsigned, Ok(Content::Chunks { signer: None, trailers: true })));
    let signed = parse("STREAMING-AWS4-HMAC-SHA256-PAYLOAD");
    assert!(matches!(signed, Ok(Content::Chunks { signer: Some(_), trailers: false })));
    let hash = parse(SEED).expect("a hash");
    assert!(matches!(hash, Content::Hash(hash) if hash[0] == 0x4f));
    parse("STREAMING").expect_err("nobody knows it");
}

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
