use super::*;

const HEADER: VolumeHeader =
    VolumeHeader { shelf: Uuid::from_u128(7), id: VolumeId::new(3), created_ms: 0x1122 };
const FOOTER: VolumeFooter = VolumeFooter {
    shelf: Uuid::from_u128(7),
    id: VolumeId::new(3),
    closed_ms: 0x1122,
    chunks: 2,
    end: 9304,
    parity: None,
};
const META: ShelfMeta =
    ShelfMeta { id: ShelfId::new(7), uuid: Uuid::from_u128(0x0123_4567), disk: Disk::Hdd };

#[test]
fn test_header_bytes() {
    let mut expected = b"OUROVOL\0\x01\0\0\0\0\0\0\0".to_vec();
    expected.extend(7_u128.to_be_bytes());
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0, 0x22, 0x11, 0, 0, 0, 0, 0, 0]);
    expected.resize(4092, 0);
    expected.extend(crc32c::crc32c(&expected).to_le_bytes());
    assert_eq!(HEADER.encode(), expected);
    assert_eq!(VolumeHeader::decode(&expected), Ok(HEADER));
}

#[test]
fn test_a_header_is_refused_with_damage_and_other_versions() {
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
    assert_eq!(check(&page, VOLUME_MAGIC, VOLUME_VERSION), Err(NEWER));
}

#[test]
fn test_footer_bytes() {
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
fn test_a_footer_is_refused_with_damage() {
    let buf = FOOTER.encode();
    for at in 0..buf.len() {
        let mut damaged = buf.clone();
        damaged[at] ^= 1;
        assert!(VolumeFooter::decode(&damaged).is_err(), "byte {at}");
    }
    assert!(VolumeFooter::decode(&buf[..64]).is_err());
}

#[test]
fn test_a_footer_of_parity_says_how_much_there_is() {
    assert_eq!(FOOTER.kind(), VolumeKind::Data);
    let footer = VolumeFooter { parity: Some(0x1234), ..FOOTER };
    let page = footer.encode();
    assert_eq!((page[10], &page[64..72]), (1, &[0x34, 0x12, 0, 0, 0, 0, 0, 0][..]));
    let decoded = VolumeFooter::decode(&page).expect("it is whole");
    assert_eq!((decoded, decoded.kind()), (footer, VolumeKind::Parity));
}

#[test]
fn test_meta_round_trips() {
    assert_eq!(ShelfMeta::decode(&META.encode()), Ok(META));
}

#[test]
fn test_meta_with_any_byte_damaged_is_refused() {
    for at in 0..META_LEN {
        let mut buf = META.encode();
        buf[at] ^= 0x10;
        assert!(ShelfMeta::decode(&buf).is_err(), "byte {at}");
    }
    assert!(ShelfMeta::decode(&META.encode()[1..]).is_err());
}

#[test]
fn test_meta_of_a_newer_version_is_refused() {
    let mut buf = META.encode();
    buf[8] = 2;
    seal(&mut buf);
    assert_eq!(ShelfMeta::decode(&buf), Err(NEWER));
}
