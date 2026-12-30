use super::*;
use crate::format::NEWER;

const HEADER: VolumeHeader =
    VolumeHeader { shelf: Uuid::from_u128(7), id: VolumeId::new(3), created_ms: 0x1122 };

#[test]
fn test_bytes() {
    let mut expected = b"OUROVOL\0\x01\0\0\0\0\0\0\0".to_vec();
    expected.extend(7_u128.to_be_bytes());
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0, 0x22, 0x11, 0, 0, 0, 0, 0, 0]);
    expected.resize(4092, 0);
    expected.extend(crc32c::crc32c(&expected).to_le_bytes());
    assert_eq!(HEADER.encode(), expected);
    assert_eq!(VolumeHeader::decode(&expected), Ok(HEADER));
}

#[test]
fn test_decode_refuses_damage_and_other_versions() {
    let buf = HEADER.encode();
    for at in 0..buf.len() {
        let mut damaged = buf.clone();
        damaged[at] ^= 1;
        assert!(VolumeHeader::decode(&damaged).is_err(), "byte {at}");
        assert!(VolumeHeader::decode(&buf[..at]).is_err(), "cut off at {at}");
    }
    let mut newer = buf;
    newer[8] = 3;
    seal(&mut newer);
    assert_eq!(VolumeHeader::decode(&newer), Err(NEWER));
}

#[test]
fn test_a_volume_with_parity_is_refused_by_who_wants_chunks() {
    let page = HEADER.encode_for_parity();
    assert_eq!(VolumeHeader::decode(&page), Err("it has parity, and no chunks"));
    // What does not know of parity
    assert_eq!(check(&page, MAGIC, VERSION), Err(NEWER));
}
