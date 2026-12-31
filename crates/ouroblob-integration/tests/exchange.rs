//! Clients that ask a node for many small things in one stream, while things go wrong.
#![cfg(compio_sim)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::time::sleep;
use compio::time::timeout;
use compio_sim::fs::Disk;
use compio_sim::fs::DiskFaults;
use compio_sim::fs::DiskOp;
use compio_sim::fs::OpFilter;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedSender;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_integration::ServerProcess;
use ouroblob_meta::MemoryStore;
use ouroblob_proto::Cancel;
use ouroblob_proto::FIRST_LIMITS;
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

const SECOND: Duration = Duration::from_secs(1);
/// So many requests a stream can have open.
const MOST: u64 = FIRST_LIMITS.requests as u64;
/// How many bytes of small writes a slot takes at once: an eighth of what it may have in memory.
const WRITES_OF_SLOT: u64 = 4 << 20;

fn chunk(len: usize) -> WriteRequest {
    let data = Bytes::from(vec![below(256) as u8; len]);
    WriteRequest {
        crc32c: crc32c::crc32c(&data),
        data,
        owner: Bytes::from_static(b"owner"),
        ..WriteRequest::default()
    }
}

fn read(offset: Offset, chunk: &WriteRequest) -> Kind {
    let length = chunk.data.len() as u64;
    Kind::Read(ReadRequest { offset: Some(offset), start: 0, length, crc32c: chunk.crc32c })
}

/// Returns the code of a failure.
fn code(outcome: &Outcome) -> Option<Code> {
    let Outcome::Failure(failure) = outcome else { return None };
    Some(Code::from(failure.code as i32))
}

/// A stream, which checks that each request gets one answer at most.
struct Exchange {
    requests: UnboundedSender<Requests>,
    answers: Streaming<Responses>,
    last: u64,
    open: BTreeSet<u64>,
}

impl Exchange {
    async fn open(client: &OuroblobClient<Channel>) -> Result<Self, Status> {
        let (requests, receiver) = mpsc::unbounded();
        let answers = client.exchange(receiver).await?.into_inner();
        Ok(Self { requests, answers, last: 0, open: BTreeSet::new() })
    }

    /// Sends these in one message, and returns their ids.
    fn send(&mut self, kinds: impl IntoIterator<Item = Kind>) -> Vec<u64> {
        let requests = kinds.into_iter().map(|kind| {
            self.last += 1;
            Request { id: self.last, kind: Some(kind) }
        });
        let requests: Vec<_> = requests.collect();
        let ids: Vec<_> = requests.iter().map(|request| request.id).collect();
        self.open.extend(&ids);
        // The stream may have ended
        _ = self.requests.unbounded_send(Requests { requests });
        ids
    }

    fn cancel(&self, ids: impl IntoIterator<Item = u64>) {
        let cancel = |id| Request { id, kind: Some(Kind::Cancel(Cancel {})) };
        _ = self.requests.unbounded_send(Requests { requests: ids.into_iter().map(cancel).collect() });
    }

    /// Waits for the next answers, which are in their order.
    async fn next(&mut self) -> Result<Vec<(u64, Outcome)>, Status> {
        let message = self.answers.message().await?;
        let message = message.ok_or_else(|| Status::unavailable("the node has ended the stream"))?;
        let answers = message.responses.into_iter().map(|answer| {
            assert!(self.open.remove(&answer.id), "{} has two answers, or nobody asked", answer.id);
            (answer.id, answer.result.expect("it has one"))
        });
        Ok(answers.collect())
    }

    /// Waits until all requests have their answers.
    async fn rest(&mut self) -> Result<BTreeMap<u64, Outcome>, Status> {
        let mut found = BTreeMap::new();
        while !self.open.is_empty() {
            found.extend(self.next().await?);
        }
        Ok(found)
    }
}

/// The disk hangs, and all that wait for it give up. The node answers them at once, and does
/// everything else.
#[compio_sim::test]
async fn test_a_disk_that_hangs_keeps_no_places() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let mut exchange = Exchange::open(&node.client().await).await.expect("the node works");
    let stored = chunk(5000);
    exchange.send([Kind::Write(stored.clone())]);
    let Outcome::Written(offset) = exchange.rest().await.expect("works")[&1] else {
        panic!("the disk works")
    };

    let writes = OpFilter::any().under("/ouroblob/disk1/volumes").kinds([DiskOp::Write]);
    Disk::from_machine(node.machine()).pause_at(1, 60 * SECOND, writes);
    let hangs = Instant::now();
    // More than can be running, one round after the other
    for _ in 0..3 {
        let ids = exchange.send((0..MOST).map(|_| Kind::Write(chunk(100))));
        assert!(timeout(SECOND, exchange.next()).await.is_err(), "the disk hangs");
        exchange.cancel(ids);
        let answers = timeout(SECOND, exchange.rest()).await.expect("it is at once").expect("works");
        assert!(answers.values().all(|answer| code(answer) == Some(Code::Cancelled)), "{answers:?}");
        // Reads don't wait for writes
        exchange.send([read(offset, &stored)]);
        let answers = timeout(SECOND, exchange.rest()).await.expect("it is at once").expect("works");
        assert!(answers.values().all(|answer| matches!(answer, Outcome::Read(_))), "{answers:?}");
    }
    sleep((61 * SECOND).saturating_sub(hangs.elapsed())).await;
    let ids = exchange.send((0..MOST).map(|_| Kind::Write(chunk(100))));
    let answers = exchange.rest().await.expect("works");
    assert_eq!(answers.len(), ids.len());
    assert!(answers.values().all(|answer| matches!(answer, Outcome::Written(_))), "{answers:?}");
}

/// Clients go away at any moment, without a word or because the network is cut. All that the node
/// has for them must be free again.
#[compio_sim::test]
async fn test_clients_that_go_away_leave_nothing_behind() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    let disk = Disk::from_machine(node.machine());
    // Each of them can be on any slot
    let stay = [node.client().await, node.client().await, node.client().await, node.client().await];
    let mut offsets = Vec::new();
    for round in 0..12 {
        disk.set_faults(DiskFaults::new().slow(0.5, Duration::from_millis(1 + below(20))));
        // Then more is asked for than can be running, and the rest waits in the node
        let hangs = chance(0.5);
        if hangs {
            let writes = OpFilter::any().under("/ouroblob/disk1/volumes").kinds([DiskOp::Write]);
            disk.pause_at(1, 2 * SECOND, writes);
        }
        let client = node.client().await;
        let mut streams = Vec::new();
        for _ in 0..if hangs { 4 } else { 1 + below(4) } {
            let mut exchange = Exchange::open(&client).await.expect("the node works");
            if hangs {
                exchange.send((0..MOST).map(|_| Kind::Write(chunk(5000))));
            }
            for _ in 0..below(4) {
                let writes = (0..below(100)).map(|_| Kind::Write(chunk(below(MAX_SMALL as u64) as usize)));
                let ids = exchange.send(writes);
                exchange.cancel(ids.into_iter().filter(|_| chance(0.2)));
                exchange.send(offsets.iter().map(|(offset, chunk)| read(*offset, chunk)).take(50));
            }
            streams.push(exchange);
        }
        if chance(0.7) {
            // Some have taken a part of their answers
            _ = timeout(Duration::from_millis(below(50)), streams[0].next()).await;
        }
        if chance(0.3) {
            net::partition(Group::outside(), node.machine());
            sleep(Duration::from_millis(below(100))).await;
            drop((streams, client));
            // It finds out only after a while that nobody is there
            sleep(200 * SECOND).await;
            net::heal_all();
        } else {
            drop((streams, client));
            sleep(5 * SECOND).await;
        }

        // Others can have all that a slot has for writes, and at once
        disk.set_faults(DiskFaults::new());
        for client in &stay {
            let open = async {
                loop {
                    match Exchange::open(client).await {
                        Ok(exchange) => return exchange,
                        // Its connection was cut, too
                        Err(_) => sleep(SECOND / 10).await,
                    }
                }
            };
            let mut exchange = timeout(20 * SECOND, open).await.expect("the node works");
            let count = WRITES_OF_SLOT / (MAX_SMALL as u64 + 5);
            let chunks: Vec<_> = (0..count).map(|_| chunk(MAX_SMALL)).collect();
            exchange.send(chunks.iter().cloned().map(Kind::Write));
            let answers = exchange.rest().await.expect("works");
            for (answer, chunk) in answers.values().zip(chunks) {
                let Outcome::Written(offset) = answer else { panic!("round {round}: {answer:?}") };
                offsets.push((*offset, chunk));
            }
        }
        offsets.drain(..offsets.len().saturating_sub(50));
    }
}

/// When the connections break, a stream says so, and what had its answer is there.
#[compio_sim::test]
async fn test_what_has_an_answer_is_there_when_connections_break() {
    let node = ServerProcess::spawn(MemoryStore::new(), 2);
    let client = node.client().await;
    let mut stored = Vec::new();
    for _ in 0..20 {
        let Ok(mut exchange) = Exchange::open(&client).await else { continue };
        let chunks: Vec<_> = (0..MOST).map(|_| chunk(below(5000) as usize + 1)).collect();
        exchange.send(chunks.iter().cloned().map(Kind::Write));
        let write = async {
            loop {
                match exchange.next().await {
                    Ok(answers) => stored.extend(answers.into_iter().map(|(id, answer)| {
                        let Outcome::Written(offset) = answer else { panic!("{id}: {answer:?}") };
                        (offset, chunks[id as usize - 1].clone())
                    })),
                    Err(status) => return status,
                }
                if exchange.open.is_empty() {
                    std::future::pending::<()>().await;
                }
            }
        };
        let cut = async {
            sleep(Duration::from_micros(below(3000))).await;
            net::reset(Group::all(), Group::all());
        };
        let status = timeout(20 * SECOND, async { futures_util::join!(write, cut).0 }).await;
        assert!(status.is_ok(), "nobody tells that the connection is gone");
    }
    let mut exchange = Exchange::open(&client).await.expect("the node works");
    for stored in stored.chunks(100) {
        exchange.send(stored.iter().map(|(offset, chunk)| read(*offset, chunk)));
        let answers = exchange.rest().await.expect("works");
        for (answer, (_, chunk)) in answers.values().zip(stored) {
            assert!(matches!(answer, Outcome::Read(read) if read.data == chunk.data), "{answer:?}");
        }
    }
}

/// One stream has as much to do as the slot does at once, and so has a second one. A third one
/// with a single request gets its turn as soon as the second one.
#[compio_sim::test]
async fn test_streams_take_turns() {
    let node = ServerProcess::spawn(MemoryStore::new(), 1);
    // One connection, and so one slot
    let client = node.client().await;
    let mut streams = Vec::new();
    for _ in 0..3 {
        streams.push(Exchange::open(&client).await.expect("the node works"));
    }
    streams[0].send([Kind::Write(chunk(100))]);
    streams[0].rest().await.expect("works");
    let slow = DiskFaults::new().slow(1.0, Duration::from_millis(50));
    Disk::from_machine(node.machine()).set_faults(slow);
    for (exchange, count) in streams.iter_mut().zip([MOST, MOST, 1]) {
        exchange.send((0..count).map(|_| Kind::Write(chunk(100))));
        // They arrive one after the other
        sleep(Duration::from_millis(1)).await;
    }
    let ended = streams.iter_mut().map(async |exchange| {
        exchange.rest().await.expect("works");
        Instant::now()
    });
    let ended = futures_util::future::join_all(ended).await;
    assert!(ended[0] < ended[1] && ended[2] <= ended[1], "{ended:?}");
}
