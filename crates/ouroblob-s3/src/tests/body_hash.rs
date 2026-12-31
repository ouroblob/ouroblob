use futures_util::future::join_all;

use super::*;

/// Returns bytes that are not the same in any two pieces.
fn data(length: usize) -> Bytes {
    (0..length).map(|index| (index * 7 + (index >> 8) * 31) as u8).collect::<Vec<_>>().into()
}

/// Hashes data that comes in pieces of that size.
async fn hash(data: &Bytes, piece: usize) -> [u8; 16] {
    let mut hash = BodyHash::default();
    for start in (0..data.len()).step_by(piece) {
        let piece = data.slice(start..data.len().min(start + piece));
        hash.update(&piece).await;
        if let Some(stream) = &hash.stream {
            let waiting = lock(stream).waiting + hash.step_length;
            assert!(waiting <= MAX_WAITING + 2 * STEP + piece.len(), "{waiting} bytes wait");
        }
    }
    hash.finish().await
}

#[compio::test]
async fn test_the_hash_is_that_of_all_pieces_in_their_order() {
    let all = data(9 << 20);
    for length in [0, 1, INLINE - 1, INLINE, INLINE + 1, INLINE + STEP, all.len()] {
        let data = all.slice(..length);
        let expected: [u8; 16] = Md5::digest(&data).into();
        for piece in [1000, 65_536, 3 << 20, 16 << 20] {
            assert_eq!(hash(&data, piece).await, expected, "{length} bytes in pieces of {piece}");
        }
    }
}

#[compio::test]
async fn test_many_bodies_at_once() {
    // More than there are threads
    let bodies: Vec<_> = (0..100).map(|index| data(3 << 20).slice(index..)).collect();
    let hashes = join_all(bodies.iter().map(|data| hash(data, 50_000))).await;
    for (data, hash) in bodies.iter().zip(hashes) {
        assert_eq!(hash, <[u8; 16]>::from(Md5::digest(data)));
    }
    // One that is given up stops nobody
    let mut given_up = BodyHash::default();
    for _ in 0..3 {
        given_up.update(&bodies[0]).await;
    }
    drop(given_up);
    assert_eq!(hash(&bodies[0], 1 << 20).await, <[u8; 16]>::from(Md5::digest(&bodies[0])));
    let workers = lock(&WORKERS).count;
    assert!(
        (1..=thread::available_parallelism().expect("it is known").get()).contains(&workers),
        "{workers}"
    );
}

#[compio::test]
async fn test_only_large_bodies_go_to_other_threads() {
    let mut hash = BodyHash::default();
    hash.update(&data(INLINE - 1)).await;
    assert!(hash.stream.is_none());
    hash.update(&data(1)).await;
    let before = hash.length;
    hash.update(&data(STEP)).await;
    let stream = hash.stream.clone().expect("another thread goes on");
    assert_eq!((hash.length, hash.step_length), (before, 0));
    // It has it, and the hash that was here is there
    let expected: [u8; 16] = Md5::digest([data(INLINE - 1), data(1), data(STEP)].concat()).into();
    assert_eq!((hash.finish().await, lock(&stream).waiting), (expected, 0));
}
