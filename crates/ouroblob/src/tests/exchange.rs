use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use compio::time::timeout;
use futures_util::future::join_all;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::client::Endpoint;
use grpc_compio::codec::Streaming;
use grpc_compio::server::Server;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::DiskStats;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_proto::Failure;
use ouroblob_proto::MAX_SMALL;
use ouroblob_proto::ReadResponse;
use ouroblob_proto::Response;
use ouroblob_proto::WriteAck;
use ouroblob_proto::ouroblob_server::Ouroblob;
use ouroblob_proto::ouroblob_server::OuroblobServer;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::Uuid;

use super::*;
use crate::objects::Client;
use crate::objects::ReaderOptions;
use crate::objects::WriterOptions;

const SECOND: Duration = Duration::from_secs(1);

/// What a node has seen.
#[derive(Debug, Default)]
struct Seen {
    streams: AtomicUsize,
    ended: AtomicUsize,
    messages: AtomicUsize,
    requests: AtomicUsize,
    cancels: AtomicUsize,
    /// Whether it doesn't know the call.
    is_old: AtomicBool,
    /// How often it was asked with the other calls.
    others: AtomicUsize,
    /// How many of the next writes find that it has too much to do, and whether all reads do.
    refuses: AtomicUsize,
    refuses_reads: AtomicBool,
}

/// A node without disks. The owner of a chunk tells it what to do with it.
#[derive(Clone, Debug)]
struct Fake(Arc<Seen>);

impl Ouroblob for Fake {
    type WriteStream = LocalBoxStream<'static, Result<WriteAck, Status>>;
    type ReadStream = LocalBoxStream<'static, Result<ReadResponse, Status>>;
    type ExchangeStream = LocalBoxStream<'static, Result<Responses, Status>>;

    async fn write(
        &self,
        request: grpc_compio::Request<Streaming<WriteRequest>>,
    ) -> Result<grpc_compio::Response<Self::WriteStream>, Status> {
        self.0.others.fetch_add(1, Relaxed);
        let offset = Some(ouroblob_proto::Offset { shelf: 1, volume: 2, position: 3 });
        let ack = move |chunk: Result<_, _>| chunk.map(|_| WriteAck { offset, ..WriteAck::default() });
        Ok(grpc_compio::Response::new(request.into_inner().map(ack).boxed_local()))
    }

    async fn read(
        &self,
        read: grpc_compio::Request<ReadRequest>,
    ) -> Result<grpc_compio::Response<Self::ReadStream>, Status> {
        self.0.others.fetch_add(1, Relaxed);
        let data = Bytes::from(vec![0; read.into_inner().length as usize]);
        let crc32c = crc32c(&data);
        let answer = Ok(ReadResponse { data, crc32c });
        Ok(grpc_compio::Response::new(stream::iter([answer]).boxed_local()))
    }

    async fn exchange(
        &self,
        request: grpc_compio::Request<Streaming<Requests>>,
    ) -> Result<grpc_compio::Response<Self::ExchangeStream>, Status> {
        if self.0.is_old.load(Relaxed) {
            return Err(Status::unimplemented("what is that?"));
        }
        self.0.streams.fetch_add(1, Relaxed);
        let state = (request.into_inner(), self.0.clone(), false);
        let answers = stream::unfold(state, async |(mut requests, seen, mut is_mute)| {
            let Some(message) = requests.next().await else {
                seen.ended.fetch_add(1, Relaxed);
                return None;
            };
            let Ok(message) = message else { return None };
            seen.messages.fetch_add(1, Relaxed);
            let mut answer = Responses::default();
            for Request { id, kind } in message.requests {
                let failure = |code: Code, message: &str| {
                    Some(Outcome::Failure(Failure { code: code as u32, message: message.to_owned() }))
                };
                let offset = ouroblob_proto::Offset { shelf: 1, volume: 2, position: id };
                let mut result = match kind {
                    Some(Kind::Cancel(_)) => {
                        seen.cancels.fetch_add(1, Relaxed);
                        failure(Code::Cancelled, "")
                    }
                    Some(Kind::Read(_)) if seen.refuses_reads.load(Relaxed) => {
                        failure(Code::Aborted, "too much")
                    }
                    Some(Kind::Write(_)) if seen.refuses.load(Relaxed) > 0 => {
                        seen.refuses.fetch_sub(1, Relaxed);
                        failure(Code::Aborted, "too much")
                    }
                    Some(Kind::Read(read)) => {
                        let data = Bytes::from(vec![read.start as u8; read.length as usize]);
                        // The first byte tells a wrong checksum
                        let crc32c = crc32c(&data) ^ u32::from(read.start == 13);
                        Some(Outcome::Read(ReadResponse { data, crc32c }))
                    }
                    Some(Kind::Write(chunk)) => match &chunk.owner[..] {
                        b"hold" => None,
                        b"busy" => failure(Code::Aborted, "too much"),
                        b"mute" => {
                            is_mute = true;
                            None
                        }
                        b"close" => {
                            answer.closing = true;
                            Some(Outcome::Written(offset))
                        }
                        b"break" => {
                            return Some((Err(Status::unavailable("broken")), (requests, seen, true)));
                        }
                        b"few" => {
                            answer.limits = Some(Limits { requests: 2, bytes: 1000 });
                            Some(Outcome::Written(offset))
                        }
                        _ => Some(Outcome::Written(offset)),
                    },
                    None => failure(Code::Unimplemented, ""),
                };
                if !matches!(kind_of(&result), Some(Code::Cancelled)) {
                    seen.requests.fetch_add(1, Relaxed);
                }
                result = result.filter(|_| !is_mute);
                answer.responses.extend(result.map(|result| Response { id, result: Some(result) }));
            }
            Some((Ok(answer), (requests, seen, is_mute)))
        });
        // One that has nothing to say says nothing
        let is_empty = |answer: &Result<Responses, Status>| {
            answer.as_ref().is_ok_and(|answer| *answer == Responses::default())
        };
        let answers = answers.filter(move |answer| std::future::ready(!is_empty(answer)));
        Ok(grpc_compio::Response::new(answers.boxed_local()))
    }
}

fn kind_of(result: &Option<Outcome>) -> Option<Code> {
    let Some(Outcome::Failure(failure)) = result else { return None };
    Some(Code::from(failure.code as i32))
}

/// A node, and a client of it that has told so many times that a stream has broken.
struct Pair {
    seen: Arc<Seen>,
    address: String,
    exchange: Exchange,
    broken: Rc<Cell<usize>>,
    _node: SlotsHandle,
}

impl Pair {
    async fn start() -> Self {
        let seen = Arc::new(Seen::default());
        let fake = Fake(seen.clone());
        let node = Slots::new("fake", 1)
            .add_server(move |_| {
                let service = OuroblobServer::new(fake.clone()).max_decoding_message_size(MAX_MESSAGE);
                Server::builder().listen("127.0.0.1:0".parse().expect("an address")).add_service(service)
            })
            .serve();
        node.ready().await.expect("starts");
        let plain = node.local_addrs()[0].to_string();
        let address = format!("http://{plain}");
        let broken = Rc::<Cell<usize>>::default();
        let count = broken.clone();
        let connect = move || Some(Endpoint::from_shared(address.clone()).ok()?.connect_lazy());
        let exchange = Exchange::new(connect, move |_| count.update(|count| count + 1));
        Self { seen, address: plain, exchange, broken, _node: node }
    }

    async fn write(&self, owner: &'static str) -> Result<Offset, Failed> {
        self.write_large(owner, 10).await
    }

    async fn write_large(&self, owner: &'static str, size: usize) -> Result<Offset, Failed> {
        let chunk =
            WriteRequest { data: vec![7; size].into(), owner: owner.into(), ..WriteRequest::default() };
        timeout(20 * SECOND, self.exchange.write(chunk)).await.expect("it has an answer")
    }

    fn streams(&self) -> usize {
        self.seen.streams.load(Relaxed)
    }
}

#[compio::test]
async fn test_many_requests_share_a_stream_and_its_messages() {
    let pair = Pair::start().await;
    let writes = join_all((0..1000).map(|_| pair.write("me")));
    let reads = join_all((1..=1000).map(async |length| {
        let read = ReadRequest { start: length % 7, length, ..ReadRequest::default() };
        (read, pair.exchange.read(read).await)
    }));
    let (writes, reads) = futures_util::join!(writes, reads);
    let places: std::collections::BTreeSet<_> =
        writes.into_iter().map(|offset| offset.expect("writes it").position).collect();
    assert_eq!(places.len(), 1000, "each has an answer of its own");
    for (read, data) in reads {
        assert_eq!(data.expect("reads it"), vec![read.start as u8; read.length as usize]);
    }
    assert_eq!((pair.streams(), pair.broken.get()), (1, 0));
    let messages = pair.seen.messages.load(Relaxed);
    assert!(messages < 200, "{messages} messages for 2000 requests");
    // The largest
    pair.write_large("me", MAX_SMALL).await.expect("writes it");
}

#[compio::test]
async fn test_what_the_node_says_of_a_request_is_only_for_that() {
    let pair = Pair::start().await;
    let (busy, fine) = futures_util::join!(pair.write("busy"), pair.write("me"));
    fine.expect("writes it");
    let Err(Failed::Refused(status)) = busy else { panic!("{busy:?}") };
    assert_eq!((status.code(), status.message()), (Code::Aborted, "too much"));
    let read = pair.exchange.read(ReadRequest { start: 13, length: 5, ..ReadRequest::default() }).await;
    let Err(Failed::Refused(status)) = read else { panic!("{read:?}") };
    assert_eq!(status.code(), Code::DataLoss);
    assert_eq!((pair.streams(), pair.broken.get()), (1, 0));
}

#[compio::test]
async fn test_a_request_that_is_dropped_is_cancelled() {
    let pair = Pair::start().await;
    pair.write("few").await.expect("writes it");
    // Two are open now, so the others wait
    let mut held: Vec<_> = (0..4).map(|_| Box::pin(pair.write("hold"))).collect();
    for held in &mut held {
        assert!(timeout(SECOND / 20, held).await.is_err());
    }
    assert_eq!(pair.seen.requests.load(Relaxed), 3);
    assert!(timeout(SECOND / 5, pair.write("me")).await.is_err(), "there is no room");
    drop(held);
    pair.write("me").await.expect("there is room again");
    assert_eq!(pair.seen.cancels.load(Relaxed), 2, "the others were never sent");
    sleep(7 * SECOND).await;
    pair.write("me").await.expect("the stream is fine");
    assert_eq!((pair.streams(), pair.broken.get()), (1, 0));
}

#[compio::test]
async fn test_when_a_stream_breaks_all_that_is_open_fails_and_the_next_one_works() {
    let pair = Pair::start().await;
    let held = join_all((0..100).map(|_| pair.write("hold")));
    let last = async {
        sleep(SECOND / 10).await;
        pair.write("break").await
    };
    let (held, last) = futures_util::join!(held, last);
    for result in held.into_iter().chain([last]) {
        assert!(matches!(&result, Err(Failed::Broken(status)) if status.message() == "broken"), "{result:?}");
    }
    assert_eq!(pair.broken.get(), 1, "it is one failure");
    pair.write("me").await.expect("writes it");
    assert_eq!(pair.streams(), 2);
}

#[compio::test]
async fn test_a_stream_without_any_answer_is_dead_some_time_after_somebody_gave_up() {
    let pair = Pair::start().await;
    let started = Instant::now();
    let (mute, given_up) = futures_util::join!(
        pair.write("mute"),
        timeout(SECOND, pair.exchange.write(WriteRequest::default()))
    );
    assert!(given_up.is_err());
    assert!(
        matches!(&mute, Err(Failed::Broken(status)) if status.code() == Code::DeadlineExceeded),
        "{mute:?}"
    );
    let took = started.elapsed();
    assert!((6 * SECOND..9 * SECOND).contains(&took), "{took:?}");
    assert_eq!(pair.broken.get(), 1);
    pair.write("me").await.expect("on another stream");
}

#[compio::test]
async fn test_nobody_fails_when_the_node_wants_to_close() {
    let pair = Pair::start().await;
    pair.write("few").await.expect("writes it");
    let mut held = Box::pin(pair.write("hold"));
    assert!(timeout(SECOND / 10, held.as_mut()).await.is_err());
    // What waits goes to the next stream
    let results = join_all(["close", "me", "me", "me"].map(|owner| pair.write(owner))).await;
    results.into_iter().for_each(|result| _ = result.expect("writes it"));
    assert_eq!(pair.streams(), 2);
    // The old one is there as long as it is needed
    assert_eq!(pair.seen.ended.load(Relaxed), 0);
    drop(held);
    sleep(SECOND / 5).await;
    assert_eq!(pair.seen.ended.load(Relaxed), 1);
    assert_eq!(pair.broken.get(), 0);
    let Pair { exchange, seen, .. } = &pair;
    let clone = exchange.clone();
    assert_eq!(Rc::strong_count(&clone.0), 2);
    let seen = seen.clone();
    drop(clone);
    let Pair { exchange, _node, .. } = pair;
    drop(exchange);
    sleep(SECOND / 5).await;
    assert_eq!(seen.ended.load(Relaxed), 2, "nobody needs it any more");
}

#[compio::test]
async fn test_an_older_node_is_asked_only_once() {
    let pair = Pair::start().await;
    pair.seen.is_old.store(true, Relaxed);
    let results = join_all((0..10).map(|_| pair.write("me"))).await;
    assert!(results.iter().all(|result| matches!(result, Err(Failed::Unknown))), "{results:?}");
    pair.seen.is_old.store(false, Relaxed);
    assert!(matches!(pair.write("me").await, Err(Failed::Unknown)), "it remembers that");
    pair.exchange.0.unknown.set(Instant::now().checked_sub(UNKNOWN_FOR));
    pair.write("me").await.expect("it is a newer one now");
    assert_eq!(pair.broken.get(), 0);
}

#[compio::test]
async fn test_a_node_that_is_not_there_fails_all_at_once() {
    let broken = Rc::<Cell<usize>>::default();
    let count = broken.clone();
    let address = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
        format!("http://{}", listener.local_addr().expect("it has one"))
    };
    let connect = move || Some(Endpoint::from_shared(address.clone()).ok()?.connect_lazy());
    let exchange = Exchange::new(connect, move |_| count.update(|count| count + 1));
    let results = join_all((0..10).map(|_| exchange.write(WriteRequest::default()))).await;
    assert!(results.iter().all(|result| matches!(result, Err(Failed::Broken(_)))), "{results:?}");
    assert_eq!(broken.get(), 1);
}

#[compio::test]
async fn test_small_objects_go_over_the_stream_unless_a_node_can_not() {
    // What the node has seen in the end: small requests, and other calls
    for (is_old, is_full, expected) in [(false, false, (6, 0)), (true, false, (0, 6)), (false, true, (11, 3))]
    {
        let pair = Pair::start().await;
        pair.seen.is_old.store(is_old, Relaxed);
        // It has room again after a while, but only for writes
        pair.seen.refuses.store(if is_full { 5 } else { 0 }, Relaxed);
        pair.seen.refuses_reads.store(is_full, Relaxed);
        let (meta, id) = (MemoryStore::new().connect(), NodeId::new(1));
        let shelf = NewShelf {
            uuid: Uuid::from_u128(1),
            disk: Disk::Ssd,
            zone: String::new(),
            capacity_bytes: 1 << 40,
            filesystem: String::new(),
            device: String::new(),
            serial: String::new(),
        };
        let shelf = meta.shelf_register(shelf).await.expect("the store works").id;
        let record = NodeRecord { data_address: pair.address.clone(), ..NodeRecord::default() };
        _ = meta.node_claim(id, record).await.expect("the store works");
        _ = meta.shelf_claim(shelf, id).await.expect("the store works");
        let ssd = DiskStats { shelves: 1, writable: 1, total_bytes: 1 << 40, free_bytes: 1 << 40 };
        let stats = NodeStats { ssd, ..NodeStats::default() };
        meta.node_report(id, stats).await.expect("the store works");
        let one = std::num::NonZeroU32::MIN;
        meta.config_set(BUCKET_REPLICAS, one).await.expect("the store works");

        let client = Client::new(MemoryCatalog::new(meta.clone()), meta, "");
        client.bucket_create("bucket").await.expect("the store works");
        for _ in 0..3 {
            let writer = client.object_writer("bucket", "o", WriterOptions::default()).await;
            let mut writer = writer.expect("the store works");
            writer.write(Bytes::from_static(&[0; 100])).await.expect("the node works");
            writer.close("etag", None).await.expect("the node works");
            let reader = client.object_reader("bucket", "o", ReaderOptions::default()).await;
            let data = reader.expect("it is there").read().await.expect("the node works");
            assert_eq!(data.expect("it isn't empty"), [0; 100][..]);
        }
        let (small, others) = (pair.seen.requests.load(Relaxed), pair.seen.others.load(Relaxed));
        assert_eq!((small, others), expected);
        assert_eq!(pair.broken.get(), 0);
    }
}

#[compio::test]
async fn test_a_write_waits_for_its_turn_but_not_behind_later_ones() {
    let pair = Pair::start().await;
    for _ in 0..3 {
        pair.write("me").await.expect("writes it");
    }
    // Nothing is before this one
    assert!(!pair.exchange.turn().is_waiting(SECOND));
    let mut held: Vec<_> = (0..5).map(|_| Box::pin(pair.write("hold"))).collect();
    for held in &mut held {
        assert!(futures_util::poll!(held).is_pending());
    }
    let turn = pair.exchange.turn();
    for _ in 0..5 {
        assert!(turn.is_waiting(SECOND));
        pair.write("me").await.expect("writes it");
    }
    assert!(!turn.is_waiting(SECOND), "as many later ones are written");
    let turn = pair.exchange.turn();
    sleep(Duration::from_millis(50)).await;
    assert!(turn.is_waiting(SECOND) && !turn.is_waiting(Duration::from_millis(20)));
}

#[compio::test]
async fn test_a_read_never_waits_for_writes() {
    let pair = Pair::start().await;
    // More than may be open, so that some aren't sent yet
    let mut held: Vec<_> = (0..FIRST_LIMITS.requests + 50).map(|_| Box::pin(pair.write("hold"))).collect();
    for held in &mut held {
        assert!(futures_util::poll!(held).is_pending());
    }
    for _ in 0..3 {
        let read = pair.exchange.read(ReadRequest { length: 100, ..ReadRequest::default() });
        let data = timeout(SECOND, read).await.expect("it is sent at once").expect("reads it");
        assert_eq!(data.len(), 100);
    }
    assert_eq!(pair.streams(), 1);
}
