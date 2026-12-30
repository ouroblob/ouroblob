use super::*;

#[test]
fn test_it_is_the_usual_crc32c() {
    // From the appendix of RFC 3720
    assert_eq!(crc32c(&[0; 32]), 0x8a91_36aa);
    assert_eq!(crc32c(&[0xff; 32]), 0x62a8_ab43);
    let counted: Vec<u8> = (0..32).collect();
    assert_eq!(crc32c(&counted), 0x46dd_794e);
    assert_eq!(crc32c(b""), 0);
}
