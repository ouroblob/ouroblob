use futures_util::FutureExt;

use super::*;

const MIB: u64 = 1 << 20;

fn may_enter(door: &Rc<Door>, bytes: u64) -> Option<Pass> {
    door.enter(bytes).now_or_never()
}

#[compio::test]
async fn test_chunks_go_in_one_after_the_other() {
    let door = Rc::new(Door::default());
    let first = may_enter(&door, MAX_WINDOW - MIB).expect("there is room");
    let small = may_enter(&door, MIB).expect("it is full only now");
    // This one gives up, and the others are not held up by it
    assert!(may_enter(&door, 1).is_none());
    let mut large = Box::pin(door.enter(8 * MIB));
    // Not with `timeout`, which may not even let it stand in the queue
    assert!((&mut large).now_or_never().is_none());
    let mut last = Box::pin(door.enter(MIB));
    // Room for the last, but it isn't its turn
    drop(small);
    assert!((&mut last).now_or_never().is_none());
    drop(first);
    let _passes = (large.await, last.await);
    assert_eq!(door.inside.get(), 9 * MIB);
}

#[compio::test]
async fn test_a_chunk_that_is_larger_than_the_window_may_go_alone() {
    let door = Rc::new(Door { window: Cell::new(MIB), ..Door::default() });
    let pass = may_enter(&door, 8 * MIB).expect("it is alone");
    assert!(may_enter(&door, 1).is_none());
    drop(pass);
    assert!(may_enter(&door, 1).is_some());
}

#[compio::test]
async fn test_the_window_follows_from_how_long_chunks_take() {
    let door = Rc::new(Door::default());
    let slow = |mut pass: Pass| pass.since -= SLOW;
    let mut passes = Vec::new();
    for _ in 0..8 {
        passes.push(may_enter(&door, 8 * MIB).expect("there is room"));
    }
    // All of them are slow for the same reason, so it counts once
    passes.into_iter().for_each(slow);
    assert_eq!(door.window.get(), MAX_WINDOW / 2);
    for _ in 0..10 {
        slow(may_enter(&door, MIB).expect("there is room"));
    }
    // A quarter of the window was fast
    drop(may_enter(&door, 8 * MIB).expect("there is room"));
    assert_eq!(door.window.get(), MAX_WINDOW / 2 + 2 * MIB);
}
