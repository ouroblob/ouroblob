use hyper::header::HeaderName;
use hyper::header::HeaderValue;

use super::*;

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
