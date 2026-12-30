use super::*;

/// Returns a stream with a chunk that isn't confirmed, although its turn is over.
fn overdue() -> StreamState {
    let turns = Rc::<Turns>::default();
    let turn_end = turns.take();
    for _ in 0..turn_end {
        turns.take();
        turns.confirm();
    }
    let (confirmed, _) = oneshot::channel();
    let chunk = Waiting { confirmed, turn_end, since: Instant::now() };
    let (dropped, failure) = Default::default();
    StreamState { waiting: RefCell::new([chunk].into()), turns, confirmed: Cell::default(), dropped, failure }
}

#[test]
fn test_a_stream_that_confirms_its_own_chunks_goes_on() {
    let stream = overdue();
    assert!(!stream.goes_on(ACK_TIMEOUT));
    stream.confirmed.set(Some(Instant::now()));
    assert!(stream.goes_on(ACK_TIMEOUT));
    stream.confirmed.set(Instant::now().checked_sub(ACK_TIMEOUT));
    assert!(!stream.goes_on(ACK_TIMEOUT));
}

#[test]
fn test_chunks_that_a_stream_gives_up_hold_up_nobody() {
    let stream = overdue();
    let last = stream.turns.take();
    assert!(stream.give_up() && !stream.give_up());
    // Only the last one is left, which was counted with one before it
    assert_eq!(stream.turns.take(), last + 1);
}
