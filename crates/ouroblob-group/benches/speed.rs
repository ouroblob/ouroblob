//! Measures how fast parity is computed, and a lost volume restored, on one thread:
//! `cargo bench -p ouroblob-group`.

use std::hint::black_box;
use std::time::Duration;
use std::time::Instant;

use ouroblob_group::Encoder;
use ouroblob_group::Restorer;
use ouroblob_group::Scheme;

const KIB: usize = 1024;
/// How long each is measured.
const RUN: Duration = Duration::from_millis(500);

fn main() {
    println!("in GB/s: encoding counts the data that is read, restoring the volume that is written");
    for (data, parity) in [(4, 2), (8, 3)] {
        let scheme = Scheme::new(data, parity).expect("it is valid");
        for len in [64 * KIB, 1024 * KIB, 8192 * KIB] {
            measure(scheme, len);
        }
    }
}

fn measure(scheme: Scheme, len: usize) {
    let mut rng = fastrand::Rng::with_seed(1);
    let mut volumes: Vec<Vec<u8>> =
        (0..scheme.data()).map(|_| (0..len).map(|_| rng.u8(..)).collect()).collect();
    let pieces: Vec<&[u8]> = volumes.iter().map(Vec::as_slice).collect();
    let encoder = Encoder::new(scheme);
    let encode = speed(scheme.data() * len, || encoder.encode(&pieces).expect("encodes"));
    let parity = encoder.encode(&pieces).expect("encodes");
    volumes.extend(parity);

    // With the first volume with parity, and without it, when more than one is lost
    let restore = |first_parity: usize| {
        let others: Vec<_> = (1..scheme.data()).chain([scheme.data() + first_parity]).collect();
        let pieces: Vec<&[u8]> = others.iter().map(|other| volumes[*other].as_slice()).collect();
        speed(len, || {
            let restorer = Restorer::new(scheme, 0, &others).expect("they are valid");
            restorer.restore(&pieces, len).expect("restores")
        })
    };
    println!(
        "{}+{}, {:4} KiB of each: encode {encode:5.1}, restore one {:5.1}, one of several {:5.1}",
        scheme.data(),
        scheme.parity(),
        len / KIB,
        restore(0),
        restore(1),
    );
}

/// Returns how many GB/s `work` does, which handles `bytes`.
fn speed<T>(bytes: usize, mut work: impl FnMut() -> T) -> f64 {
    black_box(work());
    let start = Instant::now();
    let mut rounds = 0.0;
    while start.elapsed() < RUN {
        black_box(work());
        rounds += 1.0;
    }
    bytes as f64 * rounds / start.elapsed().as_secs_f64() / 1e9
}
