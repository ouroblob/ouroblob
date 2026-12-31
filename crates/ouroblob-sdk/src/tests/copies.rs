use super::*;

/// Returns a stream with a chunk that isn't confirmed, although its turn is over.
fn overdue() -> StreamState {
    let stream = StreamState {
        waiting: RefCell::default(),
        sent: Cell::new(1),
        turns: Rc::default(),
        confirmed: Cell::default(),
        dropped: Cell::default(),
        failure: RefCell::default(),
    };
    add(&stream);
    let turn_end = stream.waiting.borrow()[0].turn_end;
    for _ in 0..turn_end {
        stream.turns.take();
        stream.turns.confirm();
    }
    stream
}

/// Adds a chunk that isn't sent yet.
fn add(stream: &StreamState) {
    let (confirmed, _) = oneshot::channel();
    let turn_end = stream.turns.take();
    let chunk = Waiting { confirmed, turn_end, since: Instant::now(), sign: None };
    stream.waiting.borrow_mut().push_back(chunk);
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

#[test]
fn test_only_a_chunk_that_was_sent_can_be_confirmed() {
    let stream = overdue();
    add(&stream);
    let confirmed = || WriteAck { offset: Some(ouroblob_proto::Offset::default()), go: false };
    assert!(!stream.answer(confirmed()).expect("it was sent"));
    // As a node does that takes an announcement for a chunk without data
    let error = stream.answer(confirmed()).expect_err("it was only announced");
    assert_eq!(error.code(), Code::Internal);
    assert_eq!(stream.waiting.borrow().len(), 1);
    assert!(stream.answer(WriteAck { offset: None, go: true }).expect("it was announced"));
    stream.waiting.take();
    stream.answer(WriteAck::default()).expect_err("there is none");
}

#[test]
fn test_signs_for_the_next_chunk_say_nothing_about_one_that_was_sent() {
    let stream = overdue();
    add(&stream);
    stream.answer(WriteAck::default()).expect("it is about the second one");
    assert!(!stream.goes_on(ACK_TIMEOUT));
    stream.waiting.borrow_mut().pop_front();
    assert!(stream.goes_on(Duration::from_secs(1)));
}
