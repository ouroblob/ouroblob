use std::collections::BTreeMap;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedSender;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_proto::Cancel;
use ouroblob_proto::FIRST_LIMITS;
use ouroblob_proto::MAX_REQUESTS;
use ouroblob_proto::MAX_SMALL;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::Request;
use ouroblob_proto::Requests;
use ouroblob_proto::Responses;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::request::Kind;
use ouroblob_proto::response::Result as Outcome;

use crate::node::Node;

fn chunk(seed: u64, len: usize) -> WriteRequest {
    let data: Bytes = (0..len).map(|index| (index as u64 / 7 + seed) as u8).collect();
    let crc32c = crc32c::crc32c(&data);
    WriteRequest { data, crc32c, owner: Bytes::from_static(b"owner"), ..WriteRequest::default() }
}

fn read(offset: Offset, chunk: &WriteRequest) -> ReadRequest {
    ReadRequest { offset: Some(offset), start: 0, length: chunk.data.len() as u64, crc32c: chunk.crc32c }
}

/// A stream of requests.
struct Exchange {
    /// It ends when this is dropped.
    requests: UnboundedSender<Requests>,
    answers: Streaming<Responses>,
}

impl Exchange {
    async fn open(client: &OuroblobClient<Channel>) -> Self {
        let (requests, receiver) = mpsc::unbounded();
        let answers = client.exchange(receiver).await.expect("the node knows it").into_inner();
        Self { requests, answers }
    }

    /// Sends these in one message.
    fn send(&self, requests: impl IntoIterator<Item = (u64, Kind)>) {
        let requests = requests.into_iter().map(|(id, kind)| Request { id, kind: Some(kind) });
        self.requests.unbounded_send(Requests { requests: requests.collect() }).expect("the stream is there");
    }

    /// Waits for so many answers.
    async fn take(&mut self, count: usize) -> BTreeMap<u64, Outcome> {
        let mut found = BTreeMap::new();
        while found.len() < count {
            let message = self.answers.message().await.expect("no error").expect("there are more");
            for answer in message.responses {
                let last = found.insert(answer.id, answer.result.expect("it has one"));
                assert_eq!(last, None, "{} has two answers", answer.id);
            }
        }
        assert_eq!(found.len(), count);
        found
    }

    /// Returns how it ends, and that nothing comes before that.
    async fn end(mut self) -> Result<(), Status> {
        drop(self.requests);
        assert_eq!(self.answers.message().await?, None);
        Ok(())
    }
}

fn code(outcome: &Outcome) -> Code {
    let Outcome::Failure(failure) = outcome else { panic!("it worked: {outcome:?}") };
    Code::from(i32::try_from(failure.code).expect("a code"))
}

#[compio::test]
async fn test_many_small_chunks_are_read_as_they_were_written() {
    let Some(node) = Node::start(2).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    let sizes = [1, 100, 4096, 5000, 65_535, MAX_SMALL];
    let chunks: Vec<_> = (1..=200).map(|id| chunk(id, sizes[id as usize % sizes.len()])).collect();
    exchange.send((1..).zip(&chunks).map(|(id, chunk)| (id, Kind::Write(chunk.clone()))));
    let written = exchange.take(200).await;
    let reads = written.iter().zip(&chunks).map(|((id, outcome), chunk)| {
        let Outcome::Written(offset) = outcome else { panic!("{id}: {outcome:?}") };
        (id + 200, Kind::Read(read(*offset, chunk)))
    });
    exchange.send(reads);
    let found = exchange.take(200).await;
    for ((id, outcome), chunk) in found.into_iter().zip(&chunks) {
        let Outcome::Read(read) = outcome else { panic!("{id}: {outcome:?}") };
        assert_eq!((read.data, read.crc32c), (chunk.data.clone(), chunk.crc32c), "{id}");
    }
    exchange.end().await.expect("all is answered");
    node.stop().await;
}

#[compio::test]
async fn test_what_is_wrong_with_one_request_is_only_its_answer() {
    let Some(node) = Node::start(1).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    let good = chunk(1, 1000);
    exchange.send([(1, Kind::Write(good.clone()))]);
    let Outcome::Written(offset) = exchange.take(1).await[&1] else { panic!("it is right") };
    let whole = read(offset, &good);
    let elsewhere = |offset| Kind::Read(ReadRequest { offset: Some(offset), ..whole });
    let wrong = [
        (Kind::Write(chunk(2, MAX_SMALL + 1)), Code::InvalidArgument),
        (Kind::Write(WriteRequest { crc32c: 1, ..good.clone() }), Code::InvalidArgument),
        (Kind::Write(WriteRequest { announced: 5, ..good.clone() }), Code::InvalidArgument),
        (Kind::Write(WriteRequest { owner: vec![0; 5000].into(), ..good.clone() }), Code::InvalidArgument),
        (Kind::Read(ReadRequest { length: 0, ..whole }), Code::InvalidArgument),
        (Kind::Read(ReadRequest { length: MAX_SMALL as u64 + 1, ..whole }), Code::InvalidArgument),
        (Kind::Read(ReadRequest { offset: None, ..whole }), Code::InvalidArgument),
        (Kind::Read(ReadRequest { start: 1, ..whole }), Code::OutOfRange),
        (Kind::Read(ReadRequest { crc32c: 1, ..whole }), Code::NotFound),
        (elsewhere(Offset { volume: 99, ..offset }), Code::NotFound),
        (elsewhere(Offset { shelf: 99, ..offset }), Code::FailedPrecondition),
    ];
    let count = wrong.len();
    let (kinds, codes): (Vec<_>, Vec<_>) = wrong.into_iter().unzip();
    exchange.send((2..).zip(kinds).chain([(100, Kind::Read(whole))]));
    // One that only a newer client knows
    let unknown = Requests { requests: vec![Request { id: 101, kind: None }] };
    exchange.requests.unbounded_send(unknown).expect("the stream is there");
    let mut found = exchange.take(count + 2).await;
    assert_eq!(code(&found.remove(&101).expect("an answer")), Code::Unimplemented);
    let Some(Outcome::Read(read)) = found.remove(&100) else { panic!("it is right") };
    assert_eq!(read.data, good.data);
    assert_eq!(found.values().map(code).collect::<Vec<_>>(), codes);
    exchange.end().await.expect("all is answered");
    node.stop().await;
}

#[compio::test]
async fn test_what_is_too_much_is_refused_and_the_rest_is_done() {
    let Some(node) = Node::start(1).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    let most = u64::from(FIRST_LIMITS.requests);
    exchange.send((1..=most + 100).map(|id| (id, Kind::Write(chunk(id, 100)))));
    let found = exchange.take(most as usize + 100).await;
    for (id, outcome) in &found {
        if *id <= most {
            assert!(matches!(outcome, Outcome::Written(_)), "{id}: {outcome:?}");
        } else {
            assert_eq!(code(outcome), Code::Aborted);
        }
    }
    // All of it has been answered, so there is room again. Reads have as much for themselves
    let chunks: Vec<_> = (1..=most).map(|id| (id + 400, chunk(id, 100))).collect();
    let Outcome::Written(offset) = found[&1] else { panic!("it was written") };
    let written = chunk(1, 100);
    let reads = (1..=most + 1).map(|id| (id + 700, Kind::Read(read(offset, &written))));
    exchange.send(chunks.into_iter().map(|(id, chunk)| (id, Kind::Write(chunk))).chain(reads));
    let found = exchange.take(2 * most as usize + 1).await;
    let refused: Vec<_> =
        found.iter().filter(|(_, outcome)| matches!(outcome, Outcome::Failure(_))).collect();
    assert_eq!(
        refused.iter().map(|(id, outcome)| (**id, code(outcome))).collect::<Vec<_>>(),
        [(most + 701, Code::Aborted)]
    );
    let large = FIRST_LIMITS.bytes / (MAX_SMALL as u64 + 5);
    exchange.send((1..=large + 1).map(|id| (id + 2000, Kind::Write(chunk(id, MAX_SMALL)))));
    let found = exchange.take(large as usize + 1).await;
    let refused: Vec<_> =
        found.iter().filter(|(_, outcome)| matches!(outcome, Outcome::Failure(_))).collect();
    assert_eq!(refused.len(), 1);
    assert_eq!((*refused[0].0, code(refused[0].1)), (large + 2001, Code::Aborted));
    exchange.end().await.expect("all is answered");
    node.stop().await;
}

#[compio::test]
async fn test_a_message_with_too_many_requests_ends_the_stream() {
    let Some(node) = Node::start(1).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    let cancels = |count: usize| (1..=count as u64).map(|id| (id, Kind::Cancel(Cancel {})));
    exchange.send(cancels(MAX_REQUESTS));
    exchange.send([(1, Kind::Write(chunk(1, 100)))]);
    exchange.take(1).await;
    exchange.send(cancels(MAX_REQUESTS + 1));
    let ended = exchange.end().await.expect_err("these are too many");
    assert_eq!(ended.code(), Code::InvalidArgument);
    node.stop().await;
}

#[compio::test]
async fn test_a_cancelled_request_has_one_answer() {
    let Some(node) = Node::start(1).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    let cancel = Kind::Cancel(Cancel {});
    let write = |id| Kind::Write(chunk(id, 1000));
    exchange.send([(1, write(1)), (2, write(2)), (3, write(3)), (2, cancel.clone()), (77, cancel.clone())]);
    let found = exchange.take(3).await;
    assert!(matches!((&found[&1], &found[&3]), (Outcome::Written(_), Outcome::Written(_))), "{found:?}");
    assert_eq!(code(&found[&2]), Code::Cancelled);
    // Some have begun when it comes, and some are done
    for round in 1..=100 {
        let id = round * 10;
        exchange.send([(id, write(id)), (id + 1, write(id + 1))]);
        exchange.send([(id, cancel.clone())]);
        let found = exchange.take(2).await;
        let is_cancelled = matches!(&found[&id], Outcome::Failure(_));
        assert!(!is_cancelled || code(&found[&id]) == Code::Cancelled, "{found:?}");
        assert!(matches!(found[&(id + 1)], Outcome::Written(_)), "{found:?}");
    }
    exchange.end().await.expect("all is answered");
    node.stop().await;
}

#[compio::test]
async fn test_an_id_that_comes_again_ends_the_stream() {
    let Some(node) = Node::start(1).await else { return };
    let mut exchange = Exchange::open(&node.client().await).await;
    exchange.send([(5, Kind::Write(chunk(1, 10)))]);
    exchange.take(1).await;
    exchange.send([(5, Kind::Write(chunk(1, 10)))]);
    let status = exchange.answers.message().await.expect_err("nobody could tell the answers apart");
    assert_eq!(status.code(), Code::InvalidArgument);
    node.stop().await;
}

#[compio::test]
async fn test_a_node_that_stops_asks_its_clients_to_end() {
    for ends in [true, false] {
        let Some(node) = Node::start(1).await else { return };
        let mut exchange = Exchange::open(&node.client().await).await;
        exchange.send([(1, Kind::Write(chunk(1, 10)))]);
        exchange.take(1).await;
        let started = Instant::now();
        let client = async {
            let message = exchange.answers.message().await.expect("no error").expect("something");
            assert!(message.closing);
            // It still answers
            exchange.send([(2, Kind::Write(chunk(2, 10)))]);
            assert!(matches!(exchange.take(1).await[&2], Outcome::Written(_)));
            if ends {
                exchange.end().await.expect("all is answered");
            } else {
                let status = exchange.answers.message().await.expect_err("it can't wait for ever");
                assert_eq!(status.code(), Code::Unavailable);
            }
        };
        futures_util::join!(client, node.stop());
        let took = started.elapsed();
        assert_eq!(took < Duration::from_secs(4), ends, "{took:?}");
        assert!(took < Duration::from_secs(9), "{took:?}");
    }
}
