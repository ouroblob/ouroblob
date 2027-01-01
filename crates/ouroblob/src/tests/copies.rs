use bytes::Bytes;

use super::*;

/// Returns a stream with a chunk that isn't confirmed, although its turn is over.
fn overdue() -> StreamState {
    let stream = StreamState {
        opened: Instant::now(),
        waiting: RefCell::default(),
        sent: Cell::new(1),
        announced: Cell::default(),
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
    let chunk = Waiting { request: None, confirmed, turn_end, since: Instant::now(), sign: None };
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

#[test]
fn test_a_chunk_that_nobody_waits_for_is_never_sent_and_keeps_no_data() {
    let stream = overdue();
    stream.let_go();
    // The node has it already, and still confirms it
    assert_eq!(stream.waiting.borrow().len(), 1);
    let add = |size: usize| {
        let (confirmed, receiver) = oneshot::channel();
        let data = Bytes::from(vec![7; size]);
        let request = Some(WriteRequest { data: data.clone(), ..WriteRequest::default() });
        let chunk = Waiting { request, confirmed, turn_end: 0, since: Instant::now(), sign: None };
        stream.waiting.borrow_mut().push_back(chunk);
        stream.turns.take();
        (data, receiver)
    };
    let (large, small) = (ANNOUNCED + 1, 10);
    let (first, second, third, fourth) = (add(large), add(large), add(small), add(large));
    let announced = stream.next(false).expect("the first is announced");
    assert_eq!((announced.announced, announced.data.len()), (large as u64, 0));
    // The node answers for the first, so its place stays
    drop((first.1, second.1));
    stream.let_go();
    assert!(first.0.is_unique() && second.0.is_unique());
    assert_eq!(stream.waiting.borrow().len(), 4);
    // Instead of it, the next ones come, but a large one only once there is room for it, too
    assert_eq!(stream.next(true).expect("there are others").data.len(), small);
    assert_eq!(stream.next(false).expect("there is another").announced, large as u64);
    assert_eq!(stream.next(true).expect("it has room").data.len(), large);
    assert!(stream.next(false).is_none());
    assert_eq!((stream.sent.get(), stream.waiting.borrow().len()), (3, 3));
    drop((third, fourth));
}

#[test]
fn test_small_chunks_show_only_for_a_minute_that_a_node_goes_on() {
    let stream = overdue();
    stream.turns.note_small();
    assert!(!stream.is_behind_small(ACK_TIMEOUT), "its turn is over");
    stream.waiting.take();
    add(&stream);
    for _ in 0..100 {
        stream.turns.note_small();
    }
    assert!(stream.is_behind_small(ACK_TIMEOUT));
    assert!(!stream.is_behind_small(MAX_BEHIND_SMALL));
    assert!(!overdue().is_behind_small(ACK_TIMEOUT), "it has confirmed none");
}
