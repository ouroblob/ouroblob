use super::*;

const FOOTER: VolumeFooter = VolumeFooter {
    shelf: Uuid::from_u128(7),
    id: VolumeId::new(3),
    closed_ms: 0x1122,
    chunks: 2,
    end: 9304,
    parity: None,
};

#[test]
fn test_bytes() {
    let mut expected = b"OUROEND\0\x01\0\0\0\0\0\0\0".to_vec();
    expected.extend(7_u128.to_be_bytes());
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0, 0x22, 0x11, 0, 0, 0, 0, 0, 0]);
    expected.extend([2, 0, 0, 0, 0, 0, 0, 0, 0x58, 0x24, 0, 0, 0, 0, 0, 0]);
    expected.resize(4092, 0);
    expected.extend(crc32c::crc32c(&expected).to_le_bytes());
    assert_eq!(FOOTER.encode(), expected);
    assert_eq!(VolumeFooter::decode(&expected), Ok(FOOTER));
}

#[test]
fn test_decode_refuses_damage() {
    let buf = FOOTER.encode();
    for at in 0..buf.len() {
        let mut damaged = buf.clone();
        damaged[at] ^= 1;
        assert!(VolumeFooter::decode(&damaged).is_err(), "byte {at}");
    }
    assert!(VolumeFooter::decode(&buf[..64]).is_err());
}
