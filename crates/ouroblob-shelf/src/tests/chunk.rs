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

#[test]
fn test_a_chunk_of_a_newer_version_is_refused() {
    let mut buf = HEADER_OF_CAT.encode();
    // Its data may be something else than what it looks like
    buf[4] |= 2;
    seal(&mut buf);
    assert_eq!(ChunkHeader::decode(&buf), Err("it was written by a newer version"));
}
