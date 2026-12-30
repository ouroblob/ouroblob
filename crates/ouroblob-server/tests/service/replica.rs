use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::Volume;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeId;
use ouroblob_proto::replica::VolumeKind;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeWriteEnd;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::WriteChunk;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;

use crate::node::Node;

type Client = ReplicaClient<Channel>;

fn data(seed: usize, len: usize) -> Bytes {
    (0..len).map(|index| (index / 7 * (seed + 3) + seed) as u8).collect()
}

fn start(kind: VolumeKind) -> Part {
    Part::Start(VolumeWriteStart { kind: kind.into(), length: 1000, avoid_shelves: Vec::new() })
}

fn chunk(seed: usize, len: usize) -> Part {
    let data = data(seed, len);
    Part::Chunk(WriteChunk { owner: format!("owner {seed}").into(), crc32c: crc32c::crc32c(&data), data })
}

/// Sends parts, and returns all answers.
async fn write(client: &Client, parts: Vec<Part>) -> Result<Vec<Answer>, Status> {
    let parts = parts.into_iter().map(|part| VolumeWriteRequest { part: Some(part) });
    let mut answers = client.volume_write(stream::iter(parts)).await?.into_inner();
    let mut all = Vec::new();
    while let Some(answer) = answers.message().await? {
        all.push(answer.part.expect("none is empty"));
    }
    Ok(all)
}

/// Writes a whole volume, and returns where it is and where its chunks are.
async fn volume(client: &Client, kind: VolumeKind, parts: Vec<Part>) -> (VolumeId, Vec<u64>, u64) {
    let parts = [vec![start(kind)], parts, vec![Part::End(VolumeWriteEnd {})]].concat();
    let answers = write(client, parts).await.expect("writes it");
    let [Answer::Start(id), chunks @ .., Answer::ClosedLength(len)] = &answers[..] else {
        panic!("{answers:?}");
    };
    let position = |answer: &Answer| match answer {
        Answer::Position(position) => *position,
        answer => panic!("{answer:?}"),
    };
    (*id, chunks.iter().map(position).collect(), *len)
}

async fn list(client: &Client, shelf: u64) -> Vec<Volume> {
    let volumes = client.volume_list(VolumeListRequest { shelf }).await.expect("lists them").into_inner();
    volumes.map(|volume| volume.expect("lists it")).collect().await
}

async fn read(client: &Client, id: VolumeId, start: u64, length: u64) -> Result<Vec<u8>, Status> {
    let request = VolumeReadRequest { id: Some(id), start, length };
    let mut pieces = client.volume_read(request).await?.into_inner();
    let mut all = Vec::new();
    while let Some(piece) = pieces.message().await? {
        assert_eq!(crc32c::crc32c(&piece.data), piece.crc32c);
        all.extend_from_slice(&piece.data);
    }
    Ok(all)
}

async fn chunks(client: &Client, id: VolumeId) -> Result<Vec<Found>, Status> {
    let mut chunks = client.chunk_list(ChunkListRequest { id: Some(id) }).await?.into_inner();
    let mut all = Vec::new();
    while let Some(chunk) = chunks.message().await? {
        all.push(chunk.result.expect("none is empty"));
    }
    Ok(all)
}

#[compio::test]
async fn test_a_volume_with_chunks_is_written_listed_read_and_deleted() {
    let Some(node) = Node::start(1).await else { return };
    let (client, user) = (node.replica_client().await, node.client().await);
    let lens = [0, 100_000, 8 << 20, 5, 3 << 20];
    let parts = lens.iter().enumerate().map(|(seed, len)| chunk(seed, *len)).collect();
    let (id, positions, length) = volume(&client, VolumeKind::Data, parts).await;

    let volumes = list(&client, id.shelf).await;
    assert_eq!(volumes.len(), 1);
    assert_eq!((volumes[0].id, volumes[0].kind(), volumes[0].length), (Some(id), VolumeKind::Data, length));
    assert!(volumes[0].closed && volumes[0].closed_ms > 0);

    let found = chunks(&client, id).await.expect("lists them");
    assert_eq!(found.len(), lens.len());
    for (seed, (found, position)) in found.into_iter().zip(positions).enumerate() {
        let Found::Chunk(found) = found else { panic!("{found:?}") };
        assert_eq!((found.position, found.length as usize), (position, lens[seed]));
        assert_eq!(found.owner, format!("owner {seed}"));
        // Users find it, too
        let offset = ouroblob_proto::Offset { shelf: id.shelf, volume: id.volume, position };
        let request = ReadRequest { offset: Some(offset), ..ReadRequest::default() };
        let pieces = user.read(request).await.expect("is there").into_inner();
        let pieces: Vec<_> = pieces.map(|piece| piece.expect("reads it").data).collect().await;
        assert!(pieces.concat() == data(seed, lens[seed]));
    }

    let path = node.shelf().join(format!("volumes/{}.vol", id.volume));
    let mut content = std::fs::read(path).expect("reads it");
    assert_eq!(content.len() as u64, length);
    content.resize(content.len() + 100, 0);
    assert!(read(&client, id, 0, length + 100).await.expect("reads it") == content);

    for _ in 0..2 {
        client.volume_delete(VolumeDeleteRequest { id: Some(id) }).await.expect("deletes it");
        assert!(list(&client, id.shelf).await.is_empty());
    }
    node.stop().await;
}

#[compio::test]
async fn test_what_is_not_there_or_still_written_to_is_refused() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.replica_client().await;
    let shelf = node.ctl.shelves().remove(0);
    let open = shelf.volume_create().await.expect("creates it");
    let id = VolumeId { shelf: shelf.info().id.get(), volume: open.id().get() };
    assert!(!list(&client, id.shelf).await[0].closed);
    for (id, code) in [
        (id, Code::FailedPrecondition),
        (VolumeId { volume: 99, ..id }, Code::NotFound),
        (VolumeId { shelf: 99, ..id }, Code::FailedPrecondition),
    ] {
        assert_eq!(read(&client, id, 0, 1).await.expect_err("it can't").code(), code);
        assert_eq!(chunks(&client, id).await.expect_err("it can't").code(), code);
    }
    let error = client.volume_delete(VolumeDeleteRequest { id: Some(id) }).await.expect_err("in use");
    assert_eq!(error.code(), Code::FailedPrecondition);
    drop((open, shelf));
    node.stop().await;
}
