use bytes::Bytes;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::node::Node;

const MIB: usize = 1 << 20;

fn data(len: usize) -> Bytes {
    (0..len).map(|index| (index / 7) as u8).collect()
}

async fn write(volume: &Volume, data: &Bytes) -> Offset {
    let written = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(data)).await;
    written.expect("writes it")
}

fn request(offset: Offset, data: &[u8], start: u64, length: u64) -> ReadRequest {
    let (shelf, volume) = (offset.shelf.get(), offset.volume.get());
    let offset = ouroblob_proto::Offset { shelf, volume, position: offset.position };
    ReadRequest { offset: Some(offset), start, length, crc32c: crc32c::crc32c(data) }
}

/// Reads a chunk, and checks each piece. Returns them all.
async fn read(client: &OuroblobClient<Channel>, request: ReadRequest) -> Result<Vec<Bytes>, Status> {
    let mut stream = client.read(request).await?.into_inner();
    let mut pieces = Vec::new();
    while let Some(piece) = stream.message().await? {
        assert_eq!(piece.crc32c, crc32c::crc32c(&piece.data));
        pieces.push(piece.data);
    }
    Ok(pieces)
}

#[compio::test]
async fn test_a_chunk_is_read_in_pieces() {
    let Some(node) = Node::start(2).await else { return };
    let volume = node.ctl.shelves()[0].volume_create().await.expect("creates it");
    let data = data(2 * MIB + 5);
    let offset = write(&volume, &data).await;
    let client = node.client().await;
    let all = data.len() as u64;
    for (start, length, sizes) in [
        (0, 0, &[MIB, MIB, 5][..]),
        (0, all, &[MIB, MIB, 5]),
        (3, 0, &[MIB, MIB, 2]),
        (MIB as u64 - 1, 3, &[3]),
        (all - 1, 1, &[1]),
        (all, 0, &[]),
    ] {
        let pieces = read(&client, request(offset, &data, start, length)).await.expect("reads it");
        assert_eq!(pieces.iter().map(Bytes::len).collect::<Vec<_>>(), sizes, "{length} from {start}");
        let start = start as usize;
        assert_eq!(pieces.concat(), data[start..start + sizes.iter().sum::<usize>()]);
    }
    let empty = write(&volume, &Bytes::new()).await;
    assert_eq!(read(&client, request(empty, &[], 0, 0)).await.expect("reads it").len(), 0);
    volume.close().await.expect("closes it");
    node.stop().await;
}

#[compio::test]
async fn test_why_a_read_can_fail() {
    let Some(node) = Node::start(1).await else { return };
    let volume = node.ctl.shelves()[0].volume_create().await.expect("creates it");
    let offset = write(&volume, &data(100)).await;
    let damaged = write(&volume, &data(100)).await;
    volume.close().await.expect("closes it");
    let path = node.shelf().join("volumes").join(format!("{}.vol", offset.volume));
    let mut file = std::fs::read(&path).expect("reads it");
    file[damaged.position as usize + 80] ^= 1;
    std::fs::write(path, file).expect("writes it");

    let client = node.client().await;
    let other_shelf = Offset { shelf: ShelfId::new(9), ..offset };
    let other_volume = Offset { volume: VolumeId::new(9), ..offset };
    let between = Offset { position: offset.position + 8, ..offset };
    let after = Offset { position: offset.position + (1 << 30), ..offset };
    for (request, code) in [
        (request(other_shelf, &data(100), 0, 0), Code::FailedPrecondition),
        (request(other_volume, &data(100), 0, 0), Code::NotFound),
        (request(between, &data(100), 0, 0), Code::NotFound),
        (request(after, &data(100), 0, 0), Code::NotFound),
        // One that is good, but not this one
        (request(offset, &data(101), 0, 0), Code::NotFound),
        (request(offset, &data(101), 90, 10), Code::NotFound),
        (request(damaged, &data(100), 0, 0), Code::DataLoss),
        (request(offset, &data(100), 101, 0), Code::OutOfRange),
        (request(offset, &data(100), 90, 11), Code::OutOfRange),
        (request(offset, &data(100), u64::MAX, 1), Code::OutOfRange),
        (ReadRequest::default(), Code::InvalidArgument),
    ] {
        let status = read(&client, request).await.expect_err("it is wrong");
        assert_eq!(status.code(), code, "{request:?}: {status}");
    }
    assert_eq!(read(&client, request(offset, &data(100), 0, 0)).await.expect("reads it").concat(), data(100));
    node.stop().await;
}

#[compio::test]
async fn test_only_some_volumes_stay_open() {
    let Some(node) = Node::start(1).await else { return };
    let shelf = node.ctl.shelves().remove(0);
    let client = node.client().await;
    let mut offsets = Vec::new();
    for _ in 0..70 {
        let volume = shelf.volume_create().await.expect("creates it");
        offsets.push(write(&volume, &data(100)).await);
    }
    for offset in offsets.iter().chain(&offsets) {
        assert_eq!(
            read(&client, request(*offset, &data(100), 0, 0)).await.expect("reads it").concat(),
            data(100)
        );
    }
    let files = std::fs::read_dir("/proc/self/fd").expect("lists them");
    let paths = files.filter_map(|file| std::fs::read_link(file.ok()?.path()).ok());
    let volumes = node.shelf().join("volumes");
    // The shelf itself has the directory open
    assert_eq!(paths.filter(|path| path.parent() == Some(&volumes)).count(), 64);
    drop(shelf);
    node.stop().await;
}
