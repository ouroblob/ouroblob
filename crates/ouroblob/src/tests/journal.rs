use super::*;

#[test]
fn test_a_bundle_that_is_damaged_is_none() {
    let bundle = Bytes::from_static(b"\x01\x02\0\0\0\x03\0\0\0\0\0\0\0abc");
    let found = records(&bundle).expect("it is one");
    assert_eq!(found, [&b"abc"[..], b""]);
    for length in 0..bundle.len() {
        assert_eq!(records(&bundle.slice(..length)), None, "{length} bytes");
    }
    for bad in [
        &b"\x02\x02\0\0\0\x03\0\0\0\0\0\0\0abc"[..],
        b"\x01\x02\0\0\0\x03\0\0\0\0\0\0\0abcd",
        b"\x01\0\0\0\0",
        b"\x01\xff\xff\xff\xff\x03\0\0\0",
        b"\x01\x02\0\0\0\xff\xff\xff\xff\xff\xff\xff\xffabc",
    ] {
        assert_eq!(records(&Bytes::from_static(bad)), None, "{bad:?}");
    }
}
