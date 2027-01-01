use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use super::*;

fn extents() -> Vec<Extent> {
    let offset = |shelf| Offset { shelf: ShelfId::new(shelf), volume: VolumeId::new(7), position: 4096 };
    let chunk = Chunk { length: 5, crc32c: 9, offsets: vec![offset(1), offset(2)] };
    vec![chunk.clone().into(), Extent { chunk, start: 1, size: 3 }]
}

fn value() -> ValueRecord {
    ValueRecord {
        write: Uuid::from_u128(4),
        replaced: vec![Uuid::from_u128(5), Uuid::from_u128(6)],
        attributes: [("kind".to_owned(), "cat".to_owned())].into(),
        pieces: vec![
            Piece { id: Uuid::from_u128(1), size: 8, extents: extents() },
            Piece { id: Uuid::from_u128(2), size: 1 << 40, extents: Vec::new() },
        ],
        indexes: vec![("name".to_owned(), "tom".to_owned())],
        partition: Some("p".to_owned()),
    }
}

#[test]
fn test_values_are_read_as_they_were_written() {
    for value in [ValueRecord::default(), value()] {
        let stored = value.encode(&[]);
        assert_eq!(ValueRecord::decode("key", &stored).expect("it is one"), value);
    }
    assert_eq!(value().size(), (1 << 40) + 8);
    assert!(value().has(Uuid::from_u128(2)) && !value().has(Uuid::from_u128(3)));
}

#[test]
fn test_records_of_pieces_are_read_as_they_were_written() {
    let holder = |partition, is_numbered| {
        let (namespace, key) = (Uuid::from_u128(3), "key".to_owned());
        Holder { namespace, partition, key, is_numbered }
    };
    let holders = vec![holder(None, false), holder(Some(String::new()), true)];
    for piece in [PieceRecord::default(), PieceRecord { extents: extents(), holders }] {
        assert_eq!(PieceRecord::decode("piece", &piece.encode(&[])).expect("it is one"), piece);
    }
}

#[test]
fn test_a_place_outside_of_its_chunk_is_an_error() {
    let mut extents = extents();
    extents[1].size = 5;
    let piece = PieceRecord { extents, holders: Vec::new() };
    assert!(PieceRecord::decode("piece", &piece.encode(&[])).is_err());
}

#[test]
fn test_more_bytes_than_there_can_be_are_an_error() {
    // A piece with a record of its own says how large it is, and nothing else
    let mut value = value();
    value.pieces[1].size = u64::MAX;
    assert!(ValueRecord::decode("key", &value.encode(&[])).is_err());
    value.pieces[1].size -= value.pieces[0].size;
    assert_eq!(ValueRecord::decode("key", &value.encode(&[])).expect("it is just enough").size(), u64::MAX);

    let chunk = Chunk { length: u64::MAX, crc32c: 9, offsets: Vec::new() };
    let extents = [Extent::from(chunk.clone()), Extent { chunk, start: 0, size: 1 }];
    let piece =
        |extents: &[Extent]| PieceRecord { extents: extents.to_vec(), holders: Vec::new() }.encode(&[]);
    assert!(PieceRecord::decode("piece", &piece(&extents[..1])).is_ok());
    assert!(PieceRecord::decode("piece", &piece(&extents)).is_err());
}

#[test]
fn test_a_piece_with_another_size_than_its_data_is_an_error() {
    let mut value = value();
    value.pieces[0].size += 1;
    assert!(ValueRecord::decode("key", &value.encode(&[])).is_err());
}

#[test]
fn test_a_record_remembers_the_last_writes() {
    let mut value = ValueRecord::default();
    for write in 1..=12 {
        let mut next = ValueRecord { write: Uuid::from_u128(write), ..ValueRecord::default() };
        next.replace(&value);
        value = next;
    }
    assert_eq!(value.replaced, (4..12).rev().map(Uuid::from_u128).collect::<Vec<_>>());
}

#[test]
fn test_what_a_newer_version_has_added_stays() {
    let mut old = value().encode(&[]);
    // A field with the number 50 that is a string
    old.extend([0x92, 0x03, 3, b'n', b'e', b'w']);
    let new = ValueRecord { attributes: Headers::new(), ..value() }.encode(&old);
    assert!(new.windows(3).any(|bytes| bytes == b"new"));
    assert_eq!(ValueRecord::decode("key", &new).expect("it is one").attributes, Headers::new());
}

#[test]
fn test_what_is_no_value_is_an_error() {
    assert!(ValueRecord::decode("key", b"written by somebody else").is_err());
    let newer = with_format(value().encode(&[]), 1000);
    assert!(ValueRecord::decode("key", &newer).is_err());
}
