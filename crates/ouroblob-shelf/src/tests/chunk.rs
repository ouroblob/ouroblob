use ouroblob_types::ShelfId;

use super::*;

const HEADER_OF_CAT: ChunkHeader = ChunkHeader {
    first_of_batch: true,
    owner_len: 14,
    shelf: Uuid::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10),
    volume: VolumeId::new(3),
    position: 4096,
    written_ms: 0x1122_3344,
    data_len: 5120,
    data_crc: 0xaabb_ccdd,
    owner_crc: 0x0a0b_0c0d,
};

#[test]
fn test_header_bytes() {
    let buf = HEADER_OF_CAT.encode();
    let mut expected = Vec::new();
    expected.extend(b"CHNK");
    expected.extend([1, 0]);
    expected.extend([14, 0]);
    expected.extend(1..=16);
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0]);
    expected.extend([0, 0x10, 0, 0, 0, 0, 0, 0]);
    expected.extend([0x44, 0x33, 0x22, 0x11, 0, 0, 0, 0]);
    expected.extend([0, 0x14, 0, 0]);
    expected.extend([0xdd, 0xcc, 0xbb, 0xaa]);
    expected.extend([0x0d, 0x0c, 0x0b, 0x0a]);
    expected.extend(crc32c::crc32c(&expected).to_le_bytes());
    assert_eq!(buf[..], expected[..]);
    assert_eq!(ChunkHeader::decode(&buf), Ok(HEADER_OF_CAT));
}

#[test]
fn test_decode_refuses_damage_and_impossible_lengths() {
    let buf = HEADER_OF_CAT.encode();
    for at in 0..HEADER {
        let mut damaged = buf;
        damaged[at] ^= 1;
        assert!(ChunkHeader::decode(&damaged).is_err(), "byte {at}");
        assert!(ChunkHeader::decode(&buf[..at]).is_err(), "cut off at {at}");
    }
    let too_long = u32::try_from(MAX_DATA).expect("fits") + 1;
    assert!(ChunkHeader::decode(&ChunkHeader { data_len: too_long, ..HEADER_OF_CAT }.encode()).is_err());
    assert!(ChunkHeader::decode(&ChunkHeader { owner_len: 4097, ..HEADER_OF_CAT }.encode()).is_err());
}

#[test]
fn test_sizes() {
    assert_eq!(chunk_size(5120, 14), 5208);
    assert_eq!(chunk_size(0, 0), 64);
    for (len, crcs) in [(0, 0), (1, 1), (BLOCK - 1, 1), (BLOCK, 1), (BLOCK + 1, 2), (MAX_DATA, 128)] {
        assert_eq!(data_start(len), 64 + 4 * crcs, "{len}");
    }
}

#[test]
fn test_check_blocks() {
    let data = vec![7; BLOCK + 1];
    let crcs =
        [crc32c::crc32c(&data[..BLOCK]), crc32c::crc32c(&data[BLOCK..])].map(u32::to_le_bytes).concat();
    assert_eq!(check_blocks(&data, &crcs), Ok(crc32c::crc32c(&data)));
    assert_eq!(check_blocks(&[], &[]), Ok(0));
    assert!(check_blocks(&[8; BLOCK], &crcs).is_err());
    for missing in [0, 4, 7] {
        assert!(check_blocks(&data, &crcs[..missing]).is_err(), "{missing} bytes of CRCs");
    }
}

#[test]
fn test_append_crc_is_the_crc_of_both() {
    let data: Vec<u8> = (0..3 * BLOCK as u32 + 5).map(|i| (i.wrapping_mul(i) >> 7) as u8).collect();
    for before in [0, 1, BLOCK, BLOCK + 77, 2 * BLOCK] {
        for len in [1, 100, BLOCK - 1, BLOCK] {
            let (all, block) = data[..before + len].split_at(before);
            let crc = append_crc(crc32c::crc32c(all), crc32c::crc32c(block), len);
            assert_eq!(crc, crc32c::crc32c(&data[..before + len]), "{len} bytes after {before}");
        }
    }
}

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

#[test]
fn test_a_chunk_of_a_newer_version_is_refused() {
    let mut buf = HEADER_OF_CAT.encode();
    // Its data may be something else than what it looks like
    buf[4] |= 2;
    seal(&mut buf);
    assert_eq!(ChunkHeader::decode(&buf), Err(NEWER));
}
