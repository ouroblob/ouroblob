use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use super::*;
use crate::new_chunk::ChunkPlace;
use crate::new_chunk::NewChunk;

const START: u64 = 8192;

/// Returns the bytes of a chunk at [`START`], with some before and after it.
fn chunk_bytes(len: usize) -> (Vec<u8>, Bytes) {
    let data: Bytes = (0..len).map(|at| (at / 3 + at / 1000) as u8).collect();
    let crc = crc32c::crc32c(&data);
    let chunk = NewChunk::new(Bytes::from_static(b"owner"), data.clone(), crc).expect("it is fine");
    let place = ChunkPlace {
        first_of_batch: true,
        shelf: Uuid::from_u128(7),
        volume: VolumeId::new(3),
        position: START,
        written_ms: 1,
    };
    let bytes = [&[9; 100][..], &chunk.head(place), &data, b"owner", &[9; 100]].concat();
    (bytes, data)
}

fn offset() -> Offset {
    Offset { shelf: ShelfId::new(1), volume: VolumeId::new(3), position: START }
}

#[test]
fn test_a_chunk_is_put_together_from_what_is_right_in_each() {
    for len in [0, 1, 65_536, 65_537, 300_000] {
        let (bytes, data) = chunk_bytes(len);
        let whole = Bytes::from(bytes.clone());
        let mut pieces = ChunkPieces::new(offset());
        assert_eq!(pieces.missing(), Some(START..START + 64));
        pieces.offer(START - 100, &whole);
        let chunk = pieces.finish().expect("it was all right");
        assert_eq!((chunk.data, &chunk.owner[..]), (Some(data.clone()), &b"owner"[..]));

        // Each copy is wrong at another place, and two are never wrong at the same one
        let end = 100 + 64 + len.div_ceil(BLOCK) * 4 + len + 5;
        let copies: Vec<Bytes> = [100, 100 + 64, end - 5 - len / 2, end - 1]
            .into_iter()
            .map(|at| {
                let mut copy = bytes.clone();
                copy[at] ^= 1;
                copy.into()
            })
            .collect();
        let mut pieces = ChunkPieces::new(offset());
        for copy in copies.iter().chain(&copies) {
            pieces.offer(START - 100, copy);
        }
        assert_eq!(pieces.missing(), None, "{len}");
        assert_eq!(pieces.finish().expect("it is whole").data, Some(data));
    }
}

#[test]
fn test_what_is_missing_can_be_offered_alone() {
    let (bytes, data) = chunk_bytes(200_000);
    let mut pieces = ChunkPieces::new(offset());
    let mut count = 0;
    while let Some(range) = pieces.missing() {
        let at = |position: u64| (position - START) as usize + 100;
        let piece = &bytes[at(range.start)..at(range.end)];
        let mut wrong = piece.to_vec();
        wrong[0] ^= 1;
        pieces.offer(range.start, &wrong.into());
        assert_eq!(pieces.missing(), Some(range.clone()), "it takes nothing wrong");
        pieces.offer(range.start, &Bytes::copy_from_slice(piece));
        count += 1;
    }
    // The header, the CRCs, four blocks, and the owner
    assert_eq!((count, pieces.size()), (7, Some((64 + 16 + 200_005_u64).next_multiple_of(8))));
    assert_eq!(pieces.finish().expect("it is whole").data, Some(data));
    assert!(ChunkPieces::new(offset()).finish().is_none());
}
