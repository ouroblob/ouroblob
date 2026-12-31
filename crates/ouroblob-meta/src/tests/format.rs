use super::*;

/// What this version knows of a record.
#[derive(Clone, PartialEq, Message)]
struct Known {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "2")]
    is_done: bool,
    #[prost(message, repeated, tag = "3")]
    parts: Vec<Empty>,
}

#[derive(Clone, PartialEq, Message)]
struct Empty {}

/// The same record in a newer version.
#[derive(Clone, PartialEq, Message)]
struct Newer {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(bool, tag = "2")]
    is_done: bool,
    #[prost(message, repeated, tag = "3")]
    parts: Vec<Empty>,
    #[prost(string, repeated, tag = "4")]
    tags: Vec<String>,
    #[prost(fixed32, tag = "15")]
    crc: u32,
    #[prost(double, tag = "16")]
    part: f64,
    #[prost(uint32, tag = "100")]
    format: u32,
}

fn newer(format: u32) -> Newer {
    let tags = vec!["a".into(), String::new()];
    Newer { name: "n".into(), is_done: false, parts: vec![Empty {}; 2], tags, crc: 7, part: 0.5, format }
}

#[test]
fn test_what_a_newer_version_has_written_stays() {
    for format in [0, 1, FORMAT] {
        let old = newer(format).encode_to_vec();
        let known: Known = read_record("a", &old).expect("reads it");
        let changed = Known { name: "other".into(), is_done: true, parts: vec![Empty {}] };
        assert_eq!((known.name.as_str(), known.parts.len()), ("n", 2));
        let value = keep_unknown::<Known>(changed.encode_to_vec(), &old);
        let expected = Newer { name: "other".into(), is_done: true, parts: vec![Empty {}], ..newer(format) };
        assert_eq!(Newer::decode(&*value).expect("it is whole"), expected);
        // Also the second time
        let value = keep_unknown::<Known>(known.encode_to_vec(), &value);
        assert_eq!(Newer::decode(&*value).expect("it is whole"), newer(format));
    }
    let known = Known { name: "n".into(), is_done: true, parts: vec![Empty {}] }.encode_to_vec();
    assert_eq!(keep_unknown::<Known>(Vec::new(), &known), b"");
    assert_eq!(keep_unknown::<Known>(known.clone(), b""), known);
}

#[test]
fn test_an_empty_field_of_somebody_else_covers_nothing_new() {
    // Two names, of which the last one counts, and it is empty
    let old = [newer(1).encode_to_vec(), b"\x0a\x00".to_vec()].concat();
    assert_eq!(read_record::<Known>("a", &old).expect("reads it").name, "");
    let changed = Known { name: "other".into(), ..Known::default() };
    let value = keep_unknown::<Known>(changed.encode_to_vec(), &old);
    let found = Newer::decode(&*value).expect("it is whole");
    assert_eq!((found.name, found.tags), ("other".to_owned(), newer(1).tags));
}

#[test]
fn test_a_record_with_a_higher_format_is_refused() {
    for format in [FORMAT + 1, u32::MAX] {
        let error = read_record::<Known>("a", &newer(format).encode_to_vec()).expect_err("it is newer");
        assert!(matches!(&error, Error::Invalid { key, .. } if key == "a"), "{error}");
        assert!(error.to_string().contains("knows only 3"), "{error}");
    }
    // Something else than a number
    let text = b"\xa2\x06\x01a";
    let _ = read_record::<Known>("a", text).expect_err("nobody knows what that is");
    let _ = read_record::<Known>("a", b"\x0a\x05a").expect_err("it is cut off");
}

#[test]
fn test_a_record_says_once_which_format_it_has() {
    let plain = Known { name: "n".into(), ..Known::default() }.encode_to_vec();
    let record = with_format(plain.clone(), 2);
    assert_eq!(record, [&plain[..], b"\xa0\x06\x02"].concat());
    assert_eq!(with_format(record.clone(), 2), record);
    assert_eq!(with_format(record.clone(), 1), record);
    // Whoever writes it again keeps it, and it doesn't grow. The bytes stay the same from then on
    let again = |old: &[u8]| with_format(keep_unknown::<Known>(plain.clone(), old), 2);
    let second = again(&record);
    assert_eq!((second.len(), format_of(&second)), (record.len(), 2));
    assert_eq!(read_record::<Known>("a", &second).expect("reads it").name, "n");
    assert_eq!(again(&second), second);
    assert_eq!(format_of(&with_format(record, 3)), 3);
    assert_eq!(format_of(&plain), 0);
}
