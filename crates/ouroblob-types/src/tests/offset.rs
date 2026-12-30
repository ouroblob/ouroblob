use super::*;

#[test]
fn test_an_offset_reads_back_from_its_text() {
    let offset = Offset { shelf: ShelfId::new(1), volume: VolumeId::new(3), position: 81920 };
    assert_eq!(offset.to_string(), "1:3:81920");
    assert_eq!("1:3:81920".parse(), Ok(offset));
}

#[test]
fn test_other_text_is_not_an_offset() {
    for text in ["", "1:3", "1:3:", "1:3:4096:5", "1:-3:4096", "a:b:c"] {
        assert!(text.parse::<Offset>().is_err(), "{text:?}");
    }
}
