use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use super::*;

/// Runs a test that never waits, and returns whether it was fine.
fn is_fine(most_bytes: usize, mut test: impl FnMut(&mut Random)) -> bool {
    let run = || {
        let run = pin!(run(most_bytes, async |random: &mut Random| test(random)));
        assert_eq!(run.poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(()));
    };
    catch_unwind(AssertUnwindSafe(run)).is_ok()
}

#[test]
fn test_what_is_wrong_is_found() {
    assert!(is_fine(1000, |random| assert!(random.bytes(0..500).len() < 500)));
    assert!(!is_fine(1000, |random| assert!(random.below(1000) != 7)));
    assert!(!is_fine(1000, |random| drop(Vec::<u8>::with_capacity(random.below(2000)))));
}

#[test]
fn test_the_same_seed_makes_the_same_input() {
    let input = |seed| {
        let mut random = Random::new(seed);
        let mut bytes = random.bytes(10..100);
        random.damage(&mut bytes);
        (bytes, random.text(50), random.number())
    };
    assert_eq!(input(3), input(3));
    assert_ne!(input(3), input(4));
}
