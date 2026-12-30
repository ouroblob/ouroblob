use super::*;
use crate::field::multiply;

/// Shows parity for a failed assertion.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn encode(data: usize, parity: usize, pieces: &[&[u8]]) -> Vec<Vec<u8>> {
    let scheme = Scheme::new(data, parity).expect("it is valid");
    Encoder::new(scheme).encode(pieces).expect("encodes")
}

/// Parity like this is on disks. If this test fails, the code is wrong, and not the
/// test.
#[test]
fn test_what_is_stored_keeps_its_meaning() {
    let pieces: [&[u8]; 8] = [
        b"ouroblob",
        b"",
        b"\x00\x01\x02\x04\x08\x10\x20\x40",
        b"parity",
        b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
        b"a",
        b"group of",
        b"volumes",
    ];
    let parity = encode(4, 2, &pieces[..4]);
    assert_eq!(
        parity.iter().map(|bytes| hex(bytes)).collect::<Vec<_>>(),
        ["1f1502021e054f22", "148d66a50918793b"]
    );
    let parity = encode(8, 3, &pieces);
    assert_eq!(
        parity.iter().map(|bytes| hex(bytes)).collect::<Vec<_>>(),
        ["90f7fefdfcbfacbbff", "42cdec296f19fb3d43", "a16c8dda45507af508"]
    );
}

#[test]
fn test_the_factors_never_change() {
    let factors = |data, parity, volume| Scheme::new(data, parity).expect("it is valid").factors(volume);
    assert_eq!(factors(4, 2, 1), [0, 1, 0, 0]);
    assert_eq!(factors(4, 2, 4), [1, 1, 1, 1]);
    assert_eq!(factors(4, 2, 5), [166, 70, 187, 123]);
    assert_eq!(factors(8, 3, 9), [156, 172, 153, 220, 171, 60, 151, 92]);
    assert_eq!(factors(8, 3, 10), [166, 44, 70, 38, 187, 48, 123, 72]);
}

#[test]
fn test_parity_is_the_sum_of_the_products_also_after_the_end_of_a_piece() {
    let mut rng = fastrand::Rng::with_seed(7);
    // Around the tiles, and the bytes that the CPU computes at once
    for lens in [[0, 0, 0], [1, 0, 0], [15, 33, 64], [65_536, 65_535, 65_537], [200_000, 3, 131_072]] {
        let data = lens.map(|len| (0..len).map(|_| rng.u8(..)).collect::<Vec<_>>());
        let parity = encode(3, 4, &data.each_ref().map(Vec::as_slice));
        let scheme = Scheme::new(3, 4).expect("it is valid");
        for (index, parity) in parity.iter().enumerate() {
            let factors = scheme.factors(3 + index);
            let expected = (0..lens.into_iter().max().expect("not empty")).map(|at| {
                data.iter().zip(&factors).fold(0, |sum, (piece, factor)| {
                    sum ^ multiply(piece.get(at).copied().unwrap_or(0), *factor)
                })
            });
            assert!(parity.iter().copied().eq(expected), "{lens:?}");
        }
    }
}

#[test]
fn test_wrong_numbers_are_refused() {
    for (data, parity) in [(0, 1), (1, 0), (30, 3), (usize::MAX, 1)] {
        assert!(Scheme::new(data, parity).is_err(), "{data} and {parity}");
    }
    let encoder = Encoder::new(Scheme::new(2, 1).expect("it is valid"));
    assert!(encoder.encode(&[b"one"]).is_err());
}
