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
