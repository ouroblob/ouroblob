use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use hyper::header::HeaderName;

use super::*;
use crate::encoding::unhex;

fn find(headers: &[(&'static str, &str)]) -> Result<Option<Checksum>, Code> {
    let headers =
        headers.iter().map(|(name, value)| (HeaderName::from_static(name), value.parse().expect("a value")));
    Checksum::find(&headers.collect()).map_err(|error| error.code)
}

fn check(headers: &[(&'static str, &str)], trailer: Option<&str>) -> Result<String, Code> {
    let mut checksum = find(headers)?.expect("there is one");
    checksum.update(b"1234");
    checksum.update(b"56789");
    checksum.check(|_| trailer).map(|sum| sum.value).map_err(|error| error.code)
}

#[test]
fn test_known_checksums() {
    fn base64<const N: usize>(text: &str) -> String {
        BASE64_STANDARD.encode(unhex::<N>(text).expect("hex digits"))
    }
    for (header, sum) in [
        ("x-amz-checksum-crc32", base64::<4>("cbf43926")),
        ("x-amz-checksum-crc32c", base64::<4>("e3069283")),
        ("x-amz-checksum-crc64nvme", base64::<8>("ae8b14860a799888")),
        ("x-amz-checksum-sha1", base64::<20>("f7c3bc1d808e04732adf679965ccc34ca7ae3441")),
        (
            "x-amz-checksum-sha256",
            base64::<32>("15e2b0d3c33891ebb0f1ef609ec419420c20e320ce94c65fbc8c3312448eb225"),
        ),
    ] {
        assert_eq!(check(&[(header, &sum)], None), Ok(sum.clone()));
        assert_eq!(check(&[("x-amz-trailer", header)], Some(&sum)), Ok(sum));
        assert_eq!(check(&[(header, "AAAA")], None), Err(Code::BadDigest));
        assert_eq!(check(&[("x-amz-trailer", header)], None), Err(Code::MalformedTrailerError));
    }
}

#[test]
fn test_which_headers_are_checksums() {
    let others = [("x-amz-checksum-mode", "ENABLED"), ("x-amz-checksum-algorithm", "CRC32")];
    assert!(find(&others).expect("they are fine").is_none());
    assert_eq!(find(&[("x-amz-checksum-md2", "AAAA")]).err(), Some(Code::NotImplemented));
    let two = [("x-amz-checksum-crc32", "AAAA"), ("x-amz-trailer", "X-Amz-Checksum-Sha1")];
    assert_eq!(find(&two).err(), Some(Code::InvalidRequest));
}

fn sum(algorithm: Algorithm, data: &str) -> Sum {
    let mut checksum = Checksum::new(algorithm, None);
    checksum.update(data.as_bytes());
    checksum.finish()
}

#[test]
fn test_it_is_stored_as_text() {
    let sum = sum(Algorithm::Crc32, "hello");
    assert_eq!(sum.to_string(), "CRC32:NhCmhg==");
    assert_eq!(Sum::parse("CRC32:NhCmhg=="), Some(sum));
    assert_eq!(Sum::parse("CRC32"), None);
    assert_eq!(Sum::parse("MD2:AAAA"), None);
}

#[test]
fn test_the_crcs_of_parts_make_that_of_the_whole() {
    for algorithm in [Algorithm::Crc32, Algorithm::Crc32c, Algorithm::Crc64Nvme] {
        let parts = ["1234", "", "56789"].map(|part| (sum(algorithm, part), part.len() as u64));
        let whole = Sum::of_parts(&parts, false).expect("all of them have one");
        assert_eq!(whole, sum(algorithm, "123456789"));
        assert_eq!(whole.kind(), "FULL_OBJECT");
    }
}

#[test]
fn test_a_composite_one_is_of_those_of_the_parts() {
    // What `(printf 1 | openssl sha1 -binary; printf 2 | openssl sha1 -binary) | openssl
    // sha1 -binary | base64` says
    let parts = ["1", "2"].map(|part| (sum(Algorithm::Sha1, part), 1));
    let composite = Sum::of_parts(&parts, true).expect("all of them have one");
    assert_eq!((composite.value.as_str(), composite.kind()), ("WMaRKDHfQxpSrzzYGMqjUvYNjbA=-2", "COMPOSITE"));
    assert_eq!(Sum::of_parts(&parts, false), None);
}

#[test]
fn test_parts_with_other_algorithms_have_none_together() {
    let parts = [(sum(Algorithm::Crc32, "1"), 1), (sum(Algorithm::Crc32c, "2"), 1)];
    assert_eq!(Sum::of_parts(&parts, false), None);
    assert_eq!(Sum::of_parts(&[], true), None);
}
