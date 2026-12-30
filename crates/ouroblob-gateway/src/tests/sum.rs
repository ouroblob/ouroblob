use super::*;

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
