use hyper::header::HeaderName;

use super::*;

// The examples in the documentation of S3, all with these
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const TIME: &str = "20130524T000000Z";
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn check(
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
    assert_eq!(hex(signer.sign(ALGORITHM, &hash).finalize().into_bytes()), signature);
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
    check(Method::GET, "/test.txt", "", &headers, EMPTY, signature);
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
    check(Method::PUT, "/test$file.text", "", &headers, content, signature);
}

#[test]
fn test_queries_are_sorted_and_may_have_no_value() {
    let headers =
        [("host", "examplebucket.s3.amazonaws.com"), ("x-amz-content-sha256", EMPTY), ("x-amz-date", TIME)];
    let signature = "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543";
    check(Method::GET, "/", "lifecycle", &headers, EMPTY, signature);
    let signature = "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7";
    check(Method::GET, "/", "prefix=J&max-keys=2", &headers, EMPTY, signature);
}

#[test]
fn test_presigned_url() {
    let query = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
                 &X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
                 &X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\
                 &X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    let headers = [("host", "examplebucket.s3.amazonaws.com")];
    let signature = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
    check(Method::GET, "/test.txt", query, &headers, "UNSIGNED-PAYLOAD", signature);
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
