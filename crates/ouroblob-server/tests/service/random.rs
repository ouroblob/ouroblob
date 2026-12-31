use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_proto::Cancel;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::Request;
use ouroblob_proto::Requests;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica::ChunkCheckRequest;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::ExpectedChunk;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeId;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeWriteEnd;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::WriteBytes;
use ouroblob_proto::replica::WriteChunk;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::request::Kind;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;
use prost::Message;

use crate::node::Node;

/// What this process may allocate for one call: a node reads ahead.
const MOST_BYTES: usize = 128 << 20;
/// Enough for every answer.
const PATIENCE: Duration = Duration::from_secs(20);

/// Whether something has ended with a panic. The runtime catches it.
static HAS_PANIC: AtomicBool = AtomicBool::new(false);

/// Changes the bytes of a message sometimes, and returns what they mean then, or the message
/// itself if that is nothing.
fn damaged<M: Message + Default>(random: &mut Random, message: M) -> M {
    let mut bytes = message.encode_to_vec();
    if random.once_in(2) {
        random.damage(&mut bytes);
    }
    M::decode(&bytes[..]).unwrap_or(message)
}

/// Returns a number that is often one of a shelf or a volume.
fn id(random: &mut Random) -> u64 {
    if random.once_in(4) { random.number() } else { random.below(4) as u64 }
}

fn volume(random: &mut Random) -> Option<VolumeId> {
    (!random.once_in(16)).then(|| VolumeId { shelf: id(random).min(1), volume: id(random) })
}

/// Returns data with its CRC, which is sometimes wrong.
fn data(random: &mut Random) -> (Bytes, u32) {
    let data = Bytes::from(random.bytes(0..5000));
    let crc = if random.once_in(8) { 7 } else { crc32c::crc32c(&data) };
    (data, crc)
}

/// Reads answers until the last one or an error, but not all zeros that come behind the end of
/// a volume.
async fn read_all<T>(answers: Result<grpc_compio::Response<Streaming<T>>, grpc_compio::Status>) {
    if let Ok(answers) = answers {
        let mut answers = answers.into_inner();
        for _ in 0..200 {
            let Ok(Some(_)) = answers.message().await else { return };
        }
    }
}

async fn write(client: &OuroblobClient<Channel>, data: &'static [u8]) -> Offset {
    let chunk = WriteRequest {
        data: data.into(),
        owner: "owner".into(),
        crc32c: crc32c::crc32c(data),
        sync: false,
        announced: 0,
        frees_space: false,
    };
    let mut acks = client.write(stream::iter([chunk])).await.expect("starts").into_inner();
    let ack = acks.message().await.expect("stores it").expect("one ack");
    ack.offset.expect("it has one")
}

#[compio::test]
async fn test_no_message_stops_a_node() {
    let Some(node) = Node::start(1).await else { return };
    let (client, replica) = (node.client().await, node.replica_client().await);
    let last = write(&client, b"the first chunk").await;
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        HAS_PANIC.store(true, Ordering::Relaxed);
        hook(panic);
    }));
    run(MOST_BYTES, async |random: &mut Random| {
        let call = async {
            match random.below(9) {
                8 => {
                    let mut requests = Vec::new();
                    let mut last_id = 0;
                    for _ in 0..random.below(4) {
                        let mut message = Requests::default();
                        for _ in 0..random.below(6) {
                            last_id += u64::from(!random.once_in(50));
                            let id = if random.once_in(50) { random.number() } else { last_id };
                            let (data, crc32c) = data(random);
                            let kind = match random.below(5) {
                                0 => None,
                                1 => Some(Kind::Cancel(Cancel {})),
                                2 => Some(Kind::Write(WriteRequest {
                                    data,
                                    crc32c,
                                    owner: random.bytes(0..5000).into(),
                                    announced: u64::from(random.once_in(8)),
                                    ..WriteRequest::default()
                                })),
                                _ => {
                                    let offset = if random.once_in(4) { None } else { Some(last) };
                                    let length = if random.once_in(2) { random.number() } else { 15 };
                                    let crc32c = crc32c::crc32c(b"the first chunk");
                                    Some(Kind::Read(ReadRequest { offset, start: 0, length, crc32c }))
                                }
                            };
                            // One before that has perhaps no answer yet
                            let is_cancel = matches!(kind, Some(Kind::Cancel(_)));
                            let id =
                                if is_cancel { id - random.below(3).min(id as usize) as u64 } else { id };
                            message.requests.push(Request { id, kind });
                        }
                        requests.push(damaged(random, message));
                    }
                    read_all(client.exchange(stream::iter(requests)).await).await;
                }
                0 => {
                    let chunks: Vec<_> = (0..random.below(4))
                        .map(|_| {
                            let (data, crc32c) = data(random);
                            let owner = random.bytes(0..5000).into();
                            damaged(
                                random,
                                WriteRequest {
                                    data,
                                    owner,
                                    crc32c,
                                    sync: false,
                                    announced: 0,
                                    frees_space: false,
                                },
                            )
                        })
                        .collect();
                    read_all(client.write(stream::iter(chunks)).await).await;
                }
                1 => {
                    let mut offset = last;
                    match random.below(8) {
                        0 => offset.shelf = id(random),
                        1 => offset.volume = id(random),
                        2 => offset.position = random.number(),
                        _ => {}
                    }
                    let (start, length) = (random.number(), random.number());
                    let crc32c = crc32c::crc32c(b"the first chunk");
                    let request = ReadRequest { offset: Some(offset), start, length, crc32c };
                    read_all(client.read(damaged(random, request)).await).await;
                }
                2 => {
                    let request = VolumeListRequest { shelf: id(random) };
                    read_all(replica.volume_list(request).await).await;
                }
                3 => {
                    let request = ChunkListRequest { id: volume(random) };
                    read_all(replica.chunk_list(damaged(random, request)).await).await;
                }
                4 => {
                    // The first volume has the chunk that is read
                    let id = volume(random).filter(|id| id.volume != last.volume);
                    let _ = replica.volume_delete(VolumeDeleteRequest { id }).await;
                }
                5 => {
                    let (id, start, length) = (volume(random), random.number(), random.number());
                    let request = damaged(random, VolumeReadRequest { id, start, length });
                    read_all(replica.volume_read(request).await).await;
                }
                6 => {
                    let expected = |random: &mut Random| ExpectedChunk {
                        volume: id(random),
                        position: if random.once_in(2) { last.position } else { random.number() },
                        crc32c: crc32c::crc32c(b"the first chunk"),
                    };
                    let chunks = (0..random.below(4)).map(|_| expected(random)).collect();
                    let shelf = id(random);
                    let request = damaged(random, ChunkCheckRequest { shelf, chunks });
                    let _ = replica.chunk_check(request).await;
                }
                _ => {
                    let kind = random.below(4) as i32;
                    let avoid_shelves = (0..random.below(3)).map(|_| id(random).max(2)).collect();
                    let start =
                        VolumeWriteStart { kind, length: random.number(), avoid_shelves, frees_space: false };
                    let mut parts = vec![Part::Start(start)];
                    for _ in 0..random.below(4) {
                        let (data, crc32c) = data(random);
                        parts.push(match (kind, random.below(8)) {
                            (_, 0) => Part::Start(VolumeWriteStart::default()),
                            (1, _) => Part::Chunk(WriteChunk { owner: "owner".into(), data, crc32c }),
                            _ => Part::Bytes(WriteBytes { data, crc32c }),
                        });
                    }
                    if !random.once_in(4) {
                        parts.push(Part::End(VolumeWriteEnd {}));
                    }
                    let parts: Vec<_> = parts
                        .into_iter()
                        .map(|part| damaged(random, VolumeWriteRequest { part: Some(part) }))
                        .collect();
                    read_all(replica.volume_write(stream::iter(parts)).await).await;
                }
            }
        };
        compio::time::timeout(PATIENCE, call).await.expect("it answers");
        assert!(!HAS_PANIC.load(Ordering::Relaxed), "the node has a panic");
        // It still does what it should
        if random.once_in(100) {
            let offset = write(&client, b"another one").await;
            let crc32c = crc32c::crc32c(b"another one");
            let request = ReadRequest { offset: Some(offset), start: 0, length: 0, crc32c };
            let mut data = client.read(request).await.expect("reads it").into_inner();
            assert_eq!(data.message().await.expect("reads it").expect("some").data, "another one");
        }
    })
    .await;
    node.stop().await;
}
