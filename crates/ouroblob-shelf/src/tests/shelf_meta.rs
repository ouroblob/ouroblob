use super::*;
use crate::format::NEWER;

const META: ShelfMeta =
    ShelfMeta { id: ShelfId::new(7), uuid: Uuid::from_u128(0x0123_4567), disk: Disk::Hdd };

#[test]
fn test_meta_round_trips() {
    assert_eq!(ShelfMeta::decode(&META.encode()), Ok(META));
}

#[test]
fn test_meta_with_any_byte_damaged_is_refused() {
    for at in 0..LEN {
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
