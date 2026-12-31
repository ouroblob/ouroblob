use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::stream;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_group::Encoder;
use ouroblob_group::ReplicaVolumes;
use ouroblob_group::Scheme;
use ouroblob_group::restore;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::replica::ChunkCheckRequest;
use ouroblob_proto::replica::ChunkListRequest;
use ouroblob_proto::replica::ChunkState;
use ouroblob_proto::replica::ExpectedChunk;
use ouroblob_proto::replica::Volume;
use ouroblob_proto::replica::VolumeDeleteRequest;
use ouroblob_proto::replica::VolumeId;
use ouroblob_proto::replica::VolumeKind;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::VolumeWriteEnd;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::WriteBytes;
use ouroblob_proto::replica::WriteChunk;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;

use crate::node::Node;

type Client = ReplicaClient<Channel>;

fn data(seed: usize, len: usize) -> Bytes {
    (0..len).map(|index| (index / 7 * (seed + 3) + seed) as u8).collect()
}

fn start(kind: VolumeKind) -> Part {
    Part::Start(VolumeWriteStart {
        kind: kind.into(),
        length: 1000,
        avoid_shelves: Vec::new(),
        frees_space: false,
    })
}

fn chunk(seed: usize, len: usize) -> Part {
    let data = data(seed, len);
    Part::Chunk(WriteChunk { owner: format!("owner {seed}").into(), crc32c: crc32c::crc32c(&data), data })
}

fn bytes(data: Bytes) -> Part {
    Part::Bytes(WriteBytes { crc32c: crc32c::crc32c(&data), data })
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

fn files(shelf: &Path) -> usize {
    std::fs::read_dir(shelf.join("volumes")).expect("lists it").count()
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
    assert!(volumes[0].closed && volumes[0].closed_ms > 0 && !volumes[0].abandoned);

    let found = chunks(&client, id).await.expect("lists them");
    assert_eq!(found.len(), lens.len());
    for (seed, (found, position)) in found.into_iter().zip(positions).enumerate() {
        let Found::Chunk(found) = found else { panic!("{found:?}") };
        assert_eq!((found.position, found.length as usize), (position, lens[seed]));
        assert_eq!(found.owner, format!("owner {seed}"));
        // Users find it, too
        let offset = ouroblob_proto::Offset { shelf: id.shelf, volume: id.volume, position };
        let crc32c = crc32c::crc32c(&data(seed, lens[seed]));
        let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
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
async fn test_a_lost_volume_is_restored_from_the_others() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.replica_client().await;
    let scheme = Scheme::new(2, 2).expect("it is valid");
    let mut places = Vec::new();
    let mut files = Vec::new();
    for (seed, len) in [(1, 2_500_000), (2, 70_000)] {
        let (id, _, length) = volume(&client, VolumeKind::Data, vec![chunk(seed, len)]).await;
        files.push(read(&client, id, 0, length).await.expect("reads it"));
        places.push(Some((client.clone(), id)));
    }
    let parity = Encoder::new(scheme).encode(&[&files[0], &files[1]]).expect("encodes");
    for parity in parity {
        let parity = Bytes::from(parity);
        let parts = (0..parity.len()).step_by(1 << 20);
        let parts = parts.map(|at| bytes(parity.slice(at..parity.len().min(at + (1 << 20))))).collect();
        let (id, ..) = volume(&client, VolumeKind::Parity, parts).await;
        assert!(read(&client, id, 0, parity.len() as u64).await.expect("reads it") == parity);
        let error = chunks(&client, id).await.expect_err("it has none");
        assert_eq!(error.code(), Code::FailedPrecondition);
        places.push(Some((client.clone(), id)));
    }

    // The first one, and one more, are gone
    places[0] = None;
    places[1] = None;
    let source = ReplicaVolumes::new(places);
    for (start, end) in [(0, files[0].len()), (1_048_000, 1_050_000), (2_000_000, 2_000_001)] {
        let restored = restore(&source, scheme, 0, start as u64..end as u64).await.expect("restores");
        assert!(restored == files[0][start..end], "{start}..{end}");
    }
    node.stop().await;
}

#[compio::test]
async fn test_a_volume_that_does_not_end_well_leaves_nothing() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.replica_client().await;
    let (data, parity, end) = (VolumeKind::Data, VolumeKind::Parity, Part::End(VolumeWriteEnd {}));
    let wrong = Part::Bytes(WriteBytes { data: Bytes::from_static(b"meow"), crc32c: 1 });
    let away = VolumeWriteStart { avoid_shelves: vec![1], ..VolumeWriteStart::default() };
    let away = Part::Start(VolumeWriteStart { kind: data.into(), ..away });
    for (parts, code) in [
        (vec![start(data), chunk(1, 5 << 20)], Code::Aborted),
        (vec![start(parity), chunk(1, 5)], Code::InvalidArgument),
        (vec![start(parity), wrong], Code::InvalidArgument),
        (vec![start(data), start(data)], Code::InvalidArgument),
        (vec![start(VolumeKind::Unset)], Code::InvalidArgument),
        (vec![end], Code::InvalidArgument),
        (vec![away], Code::ResourceExhausted),
    ] {
        assert_eq!(write(&client, parts).await.expect_err("it fails").code(), code);
    }

    // The client goes away
    let (parts, waiting) = mpsc::unbounded();
    let answers = client.volume_write(waiting).await.expect("starts it");
    let mut answers = answers.into_inner();
    for part in [start(data), chunk(1, 100)] {
        parts.unbounded_send(VolumeWriteRequest { part: Some(part) }).expect("it listens");
        answers.message().await.expect("goes on").expect("answers");
    }
    drop((parts, answers));
    while files(&node.shelf()) > 0 {
        compio::time::sleep(Duration::from_millis(1)).await;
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

/// A mover that is slow must not keep the node from stopping.
#[compio::test]
async fn test_a_node_stops_while_a_volume_is_written() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.replica_client().await;
    let (parts, waiting) = mpsc::unbounded();
    let mut answers = client.volume_write(waiting).await.expect("starts it").into_inner();
    parts.unbounded_send(VolumeWriteRequest { part: Some(start(VolumeKind::Data)) }).expect("it listens");
    answers.message().await.expect("goes on").expect("answers");
    let begin = std::time::Instant::now();
    node.stop().await;
    assert!(begin.elapsed() < Duration::from_secs(5));
    assert_eq!(answers.message().await.expect_err("it has stopped").code(), Code::Unavailable);
}

/// Whoever moves or repairs data must not take it for damaged.
#[compio::test]
async fn test_what_a_newer_version_has_written_is_told_from_damage() {
    let Some(node) = Node::start(1).await else { return };
    let (client, user) = (node.replica_client().await, node.client().await);
    let (id, positions, _) = volume(&client, VolumeKind::Data, vec![chunk(1, 100), chunk(2, 100)]).await;
    let path = node.shelf().join("volumes").join(format!("{}.vol", id.volume));
    // Changes a byte of a header, which is whole after that
    let change = |start: usize, len: usize, at: usize| {
        let mut file = std::fs::read(&path).expect("reads it");
        file[start + at] |= 4;
        let end = start + len - 4;
        let crc = crc32c::crc32c(&file[start..end]).to_le_bytes();
        file[end..end + 4].copy_from_slice(&crc);
        std::fs::write(&path, file).expect("writes it");
    };

    // The flags of the first chunk
    change(positions[0] as usize, 64, 4);
    let list = client.chunk_list(ChunkListRequest { id: Some(id) }).await.expect("lists them").into_inner();
    let found: Vec<_> = list.map(|chunk| chunk.expect("lists it").result).collect().await;
    assert!(matches!(&found[..], [None, ..]), "{found:?}");
    let offset = ouroblob_proto::Offset { shelf: id.shelf, volume: id.volume, position: positions[0] };
    let request =
        ReadRequest { offset: Some(offset), crc32c: crc32c::crc32c(&data(1, 100)), ..Default::default() };
    let answer = async {
        let mut pieces = user.read(request).await?.into_inner();
        pieces.message().await
    };
    assert_eq!(answer.await.expect_err("nobody knows it").code(), Code::Unimplemented);
    let both = [(id.volume, positions[0], data(1, 100)), (id.volume, positions[1], data(2, 100))];
    let expected = [ChunkState::NotChecked, ChunkState::Same];
    assert_eq!(check(&client, id.shelf, &both).await.expect("works"), expected);

    // The version of the volume
    change(0, 4096, 8);
    let listed = self::list(&client, id.shelf).await.remove(0);
    assert_eq!((listed.kind(), listed.closed, listed.abandoned), (VolumeKind::Unset, true, false));
    assert_eq!(chunks(&client, id).await.expect_err("nobody knows it").code(), Code::Unimplemented);
    assert_eq!(check(&client, id.shelf, &both).await.expect("works"), [ChunkState::NotChecked; 2]);
    node.stop().await;
}

#[compio::test]
async fn test_only_those_who_know_the_secret_are_served() {
    let Some(node) = Node::start(1).await else { return };
    let request = VolumeListRequest { shelf: node.ctl.shelves()[0].info().id.get() };
    node.replica_client().await.volume_list(request).await.expect("it knows the secret");
    let refused = node.stranger().await.volume_list(request).await.expect_err("it doesn't");
    assert_eq!(refused.code(), Code::Unauthenticated);
    node.stop().await;
}

#[compio::test]
async fn test_without_a_secret_nobody_is_served() {
    let any = "127.0.0.1:0".parse().expect("an address");
    let options = ServerOptions {
        listen: any,
        slots: NonZeroUsize::MIN,
        internal_listen: Some(any),
        sync: false,
        max_waiting: 64 << 20,
    };
    let error =
        Server::start(options, NodeId::new(1), Trust::default()).await.expect_err("anyone could call it");
    assert!(matches!(error, ouroblob_server::Error::NoSecret), "{error}");
}

/// Returns what the node says about these chunks: a volume, a position and the data that
/// should be there.
async fn check(client: &Client, shelf: u64, chunks: &[(u64, u64, Bytes)]) -> Result<Vec<ChunkState>, Status> {
    let expected = |(volume, position, data): &(u64, u64, Bytes)| ExpectedChunk {
        volume: *volume,
        position: *position,
        crc32c: crc32c::crc32c(data),
    };
    let request = ChunkCheckRequest { shelf, chunks: chunks.iter().map(expected).collect() };
    let answer = client.chunk_check(request).await?.into_inner();
    Ok(answer.states().collect())
}

#[compio::test]
async fn test_chunks_are_compared_with_what_they_should_be() {
    let Some(node) = Node::start(1).await else { return };
    let client = node.replica_client().await;
    let lens = [100_000, 8 << 20, 0, 5];
    let parts: Vec<_> = lens.iter().enumerate().map(|(seed, len)| chunk(seed, *len)).collect();
    let (id, positions, _) = volume(&client, VolumeKind::Data, parts.clone()).await;
    let (last, others, _) = volume(&client, VolumeKind::Data, parts).await;
    let (parity, ..) = volume(&client, VolumeKind::Parity, vec![bytes(data(1, 9000))]).await;

    // They are read in another order than they are asked for
    let mut chunks: Vec<_> = lens
        .iter()
        .enumerate()
        .flat_map(|(seed, len)| {
            [(last.volume, others[seed], data(seed, *len)), (id.volume, positions[seed], data(seed, *len))]
        })
        .collect();
    assert_eq!(check(&client, id.shelf, &chunks).await.expect("works"), [ChunkState::Same; 8]);
    chunks[2].2 = data(5, 7);
    chunks[3].1 += 8;
    chunks[4].1 = 1 << 40;
    chunks[5].0 = 77;
    chunks[6].0 = parity.volume;
    let expected = [
        ChunkState::Same,
        ChunkState::Same,
        ChunkState::Other,
        ChunkState::Missing,
        ChunkState::Missing,
        ChunkState::Missing,
        ChunkState::Damaged,
        ChunkState::Same,
    ];
    assert_eq!(check(&client, id.shelf, &chunks).await.expect("works"), expected);

    // A byte in the data isn't noticed, but one in the header is
    let path = node.shelf().join(format!("volumes/{}.vol", id.volume));
    let mut file = std::fs::read(&path).expect("reads it");
    file[positions[0] as usize + 1000] ^= 1;
    file[positions[1] as usize + 9] ^= 1;
    std::fs::write(&path, file).expect("writes it");
    let chunks: Vec<_> = (0..4).map(|seed| (id.volume, positions[seed], data(seed, lens[seed]))).collect();
    let expected = [ChunkState::Same, ChunkState::Damaged, ChunkState::Same, ChunkState::Same];
    assert_eq!(check(&client, id.shelf, &chunks).await.expect("works"), expected);
    assert_eq!(check(&client, id.shelf, &[]).await.expect("works"), []);

    let error = check(&client, 99, &chunks).await.expect_err("it has no such shelf");
    assert_eq!(error.code(), Code::FailedPrecondition);
    let many = vec![chunks[0].clone(); 1025];
    let error = check(&client, id.shelf, &many).await.expect_err("these are too many");
    assert_eq!(error.code(), Code::InvalidArgument);
}
