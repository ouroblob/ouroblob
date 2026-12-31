use std::collections::BTreeSet;

use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::MAX_CHUNK;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;

use crate::node::Node;

fn chunk(seed: usize, len: usize) -> WriteRequest {
    let data: Bytes = (0..len).map(|index| (index / 7 + seed) as u8).collect();
    WriteRequest {
        crc32c: crc32c::crc32c(&data),
        data,
        owner: Bytes::from_static(b"owner"),
        sync: false,
        announced: 0,
        frees_space: false,
    }
}

/// Writes chunks in one stream. Returns where they are, and how it has ended.
async fn write(
    client: &OuroblobClient<Channel>,
    chunks: Vec<WriteRequest>,
) -> (Vec<Offset>, Result<(), Status>) {
    let mut acks = client.write(stream::iter(chunks)).await.expect("starts it").into_inner();
    let mut offsets = Vec::new();
    loop {
        match acks.message().await {
            Ok(Some(ack)) => offsets.push(ack.offset.expect("every ack has one")),
            Ok(None) => return (offsets, Ok(())),
            Err(status) => return (offsets, Err(status)),
        }
    }
}

async fn read(client: &OuroblobClient<Channel>, offset: Offset, chunk: &WriteRequest) -> Bytes {
    let request = ReadRequest { offset: Some(offset), crc32c: chunk.crc32c, ..ReadRequest::default() };
    let pieces = client.read(request).await.expect("the chunk is there").into_inner();
    let pieces = pieces.map(|piece| piece.expect("reads it").data);
    pieces.collect::<Vec<_>>().await.concat().into()
}

#[compio::test]
async fn test_chunks_of_any_size_are_read_as_they_were_written() {
    let Some(node) = Node::start(2).await else { return };
    let client = node.client().await;
    let sizes = [0, 1, 4096, 100_000, MAX_CHUNK, 7, MAX_CHUNK - 1];
    let chunks: Vec<_> = sizes.iter().enumerate().map(|(seed, len)| chunk(seed, *len)).collect();
    let (offsets, ended) = write(&client, chunks.clone()).await;
    ended.expect("writes them");
    // One stream has one volume, and the acks come in its order
    assert_eq!(offsets.len(), chunks.len());
    assert!(offsets.is_sorted_by_key(|offset| (offset.volume, offset.position)), "{offsets:?}");
    for (offset, chunk) in offsets.into_iter().zip(chunks) {
        assert_eq!(read(&client, offset, &chunk).await, chunk.data);
    }
    node.stop().await;
}

#[compio::test]
async fn test_a_wrong_chunk_ends_its_stream_only() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    let wrong_crc = WriteRequest { crc32c: 1, ..chunk(2, 100) };
    let long_owner = WriteRequest { owner: vec![0; 4097].into(), ..chunk(2, 100) };
    for wrong in [wrong_crc, long_owner, chunk(2, MAX_CHUNK + 1)] {
        let bad = write(&client, vec![chunk(0, 10), chunk(1, 10), wrong, chunk(3, 10)]);
        let good = join_all((0..5).map(|seed| write(&client, vec![chunk(seed, 1000); 5])));
        let ((offsets, ended), others) = futures_util::join!(bad, good);
        assert_eq!(ended.expect_err("one is wrong").code(), Code::InvalidArgument);
        // The acks of those before it come first
        assert_eq!(offsets.len(), 2);
        assert_eq!(read(&client, offsets[1], &chunk(1, 10)).await, chunk(1, 10).data);
        for (offsets, ended) in others {
            ended.expect("they are right");
            assert_eq!(offsets.len(), 5);
        }
    }
    node.stop().await;
}

#[compio::test]
async fn test_a_full_volume_is_closed_and_the_next_one_goes_on() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    let chunk = chunk(0, MAX_CHUNK);
    let (offsets, ended) = write(&client, vec![chunk.clone(); 40]).await;
    ended.expect("writes them");
    assert_eq!(offsets.len(), 40);
    let volumes: BTreeSet<_> = offsets.iter().map(|offset| offset.volume).collect();
    assert_eq!(volumes.len(), 2);
    assert_eq!(read(&client, offsets[39], &chunk).await, chunk.data);

    let shelf = node.ctl.shelves().remove(0);
    let _dir = node.stop().await;
    let volumes = shelf.volume_list().await.expect("lists them");
    assert_eq!(volumes.len(), 2);
    for volume in volumes {
        assert!(volume.closed && volume.len < 260 << 20, "{volume:?}");
    }
}

#[compio::test]
async fn test_a_node_that_knows_no_announcements_refuses_them() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    // What it sees of one
    let request = WriteRequest { crc32c: 1, ..WriteRequest::default() };
    let (offsets, ended) = write(&client, vec![request]).await;
    assert_eq!(offsets, []);
    assert_eq!(ended.expect_err("it is no chunk").code(), Code::InvalidArgument);
    node.stop().await;
}

#[compio::test]
async fn test_a_chunk_that_was_announced_can_come() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    let announced = WriteRequest { announced: 1000, crc32c: 1, ..WriteRequest::default() };
    let requests = stream::iter([announced, chunk(1, 1000)]);
    let mut acks = client.write(requests).await.expect("starts it").into_inner();
    assert_eq!(acks.message().await.expect("works"), Some(WriteAck { offset: None, go: true }));
    let ack = acks.message().await.expect("works").expect("an ack");
    assert_eq!(read(&client, ack.offset.expect("it is there"), &chunk(1, 1000)).await, chunk(1, 1000).data);
    node.stop().await;
}

#[compio::test]
async fn test_chunks_that_are_announced_wait_for_room() {
    // One slot, so it has all the room: for 8 large chunks, and some for small ones
    let Some(node) = Node::start(1).await else { return };
    let client = node.client().await;
    let announce = async || {
        let (sender, requests) = mpsc::unbounded();
        let announced = WriteRequest { announced: MAX_CHUNK as u64, ..WriteRequest::default() };
        sender.unbounded_send(announced).expect("it listens");
        (sender, client.write(requests).await.expect("starts it").into_inner())
    };
    let mut others = Vec::new();
    for _ in 0..8 {
        let (sender, mut acks) = announce().await;
        assert!(acks.message().await.expect("it works").expect("an answer").go);
        others.push((sender, acks));
    }
    // Small chunks have room, and show that the disk works
    write(&client, vec![chunk(1, 1000)]).await.1.expect("writes it");
    // It only hears that the node is there
    let (sender, mut acks) = announce().await;
    assert_eq!(acks.message().await.expect("it works").expect("an answer"), WriteAck::default());
    // Those that are small have a room of their own
    let (small, requests) = mpsc::unbounded();
    let announced = WriteRequest { announced: 200_000, ..WriteRequest::default() };
    small.unbounded_send(announced).expect("it listens");
    let mut small_acks = client.write(requests).await.expect("starts it").into_inner();
    assert!(small_acks.message().await.expect("it works").expect("an answer").go);
    small.unbounded_send(chunk(3, 200_000)).expect("it listens");
    small_acks.message().await.expect("writes it").expect("an answer").offset.expect("it is written");
    // The place of one that goes away is free
    others.pop();
    let mut signs = 0;
    while !acks.message().await.expect("it works").expect("an answer").go {
        signs += 1;
    }
    assert!(signs <= 1, "{signs}");
    // It announces another one instead, for which only the room of the first is left
    let announced = WriteRequest { announced: MAX_CHUNK as u64, ..WriteRequest::default() };
    sender.unbounded_send(announced).expect("it listens");
    assert!(acks.message().await.expect("it works").expect("an answer").go);
    sender.unbounded_send(chunk(2, MAX_CHUNK)).expect("it listens");
    drop(sender);
    let ack = acks.message().await.expect("writes it").expect("an answer");
    assert_eq!(
        read(&client, ack.offset.expect("it is written"), &chunk(2, MAX_CHUNK)).await.len(),
        MAX_CHUNK
    );
    drop(others);
    node.stop().await;
}
