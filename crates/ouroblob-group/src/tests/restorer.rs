use super::*;
use crate::encoder::Encoder;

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
