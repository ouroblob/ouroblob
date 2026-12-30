use super::*;

#[test]
fn test_products_are_those_of_the_polynomial() {
    assert_eq!(multiply(2, 0x80), 0x1D);
    assert_eq!(multiply(0x53, 1), 0x53);
    assert_eq!(multiply(0x53, 0), 0);
    assert_eq!(multiply(0xFF, 0xFF), 0xE2);
}

#[test]
fn test_dividing_undoes_a_product() {
    for a in 0..=255 {
        for b in 1..=255 {
            assert_eq!(divide(multiply(a, b), b), a);
        }
    }
}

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

/// Makes a group of volumes with different lengths, some of them empty.
fn group(scheme: Scheme, rng: &mut fastrand::Rng, max: usize) -> Vec<Vec<u8>> {
    let mut volumes: Vec<Vec<u8>> = (0..scheme.data())
        .map(|_| {
            let len = if rng.u8(..5) == 0 { 0 } else { rng.usize(..=max) };
            (0..len).map(|_| rng.u8(..)).collect()
        })
        .collect();
    let pieces: Vec<&[u8]> = volumes.iter().map(Vec::as_slice).collect();
    let parity = Encoder::new(scheme).encode(&pieces).expect("encodes");
    volumes.extend(parity);
    volumes
}

/// Restores a range of a volume, and checks it.
fn check(scheme: Scheme, volumes: &[Vec<u8>], lost: usize, others: &[usize], start: usize, len: usize) {
    let piece = |volume: usize| {
        let volume = &volumes[volume];
        &volume[start.min(volume.len())..(start + len).min(volume.len())]
    };
    let pieces: Vec<_> = others.iter().map(|other| piece(*other)).collect();
    let restorer = Restorer::new(scheme, lost, others).expect("they are valid");
    let mut expected = piece(lost).to_vec();
    expected.resize(len, 0);
    let restored = restorer.restore(&pieces, len).expect("restores");
    assert!(restored == expected, "{scheme:?}: {lost} from {others:?}, {len} bytes at {start}");
}

#[test]
fn test_every_volume_comes_back_from_any_others() {
    let mut rng = fastrand::Rng::with_seed(1);
    for (data, parity) in (1..=6).flat_map(|data| (1..=4).map(move |parity| (data, parity))) {
        let scheme = Scheme::new(data, parity).expect("it is valid");
        let volumes = group(scheme, &mut rng, 100);
        let longest = volumes.last().expect("one with parity").len();
        for set in 0_u32..1 << scheme.volumes() {
            if set.count_ones() as usize != data {
                continue;
            }
            let (others, lost): (Vec<_>, Vec<_>) =
                (0..scheme.volumes()).partition(|volume| set >> volume & 1 != 0);
            lost.iter().for_each(|lost| check(scheme, &volumes, *lost, &others, 0, longest));
        }
    }
}

#[test]
fn test_any_range_of_large_groups_comes_back() {
    let mut rng = fastrand::Rng::with_seed(2);
    for _ in 0..200 {
        let data = rng.usize(1..=28);
        let scheme = Scheme::new(data, rng.usize(1..=32 - data)).expect("it is valid");
        let volumes = group(scheme, &mut rng, 10_000);
        let mut order: Vec<_> = (0..scheme.volumes()).collect();
        rng.shuffle(&mut order);
        // Some of it may be after the end of all
        let (start, len) = (rng.usize(..10_000), rng.usize(..5_000));
        check(scheme, &volumes, order[data], &order[..data], start, len);
    }
}

#[test]
fn test_wrong_arguments_are_refused() {
    let scheme = Scheme::new(2, 2).expect("it is valid");
    for (lost, others) in
        [(0, vec![1]), (0, vec![1, 2, 3]), (0, vec![1, 1]), (0, vec![1, 4]), (4, vec![1, 2])]
    {
        assert!(Restorer::new(scheme, lost, &others).is_err(), "{lost} from {others:?}");
    }
    let restorer = Restorer::new(scheme, 0, &[1, 2]).expect("they are valid");
    assert!(restorer.restore(&[b"one"], 3).is_err());
    assert!(restorer.restore(&[b"one", b"four"], 3).is_err());
}
