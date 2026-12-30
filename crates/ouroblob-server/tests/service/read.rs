use bytes::Bytes;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_shelf::Volume;
use ouroblob_types::Offset;

use crate::node::Node;

const MIB: usize = 1 << 20;

fn data(len: usize) -> Bytes {
    (0..len).map(|index| (index / 7) as u8).collect()
}

async fn write(volume: &Volume, data: &Bytes) -> Offset {
    let written = volume.write(Bytes::new(), data.clone(), crc32c::crc32c(data)).await;
    written.expect("writes it")
}

fn request(offset: Offset, start: u64, length: u64) -> ReadRequest {
    let (shelf, volume) = (offset.shelf.get(), offset.volume.get());
    let offset = ouroblob_proto::Offset { shelf, volume, position: offset.position };
    ReadRequest { offset: Some(offset), start, length }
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
        let pieces = read(&client, request(offset, start, length)).await.expect("reads it");
        assert_eq!(pieces.iter().map(Bytes::len).collect::<Vec<_>>(), sizes, "{length} from {start}");
        let start = start as usize;
        assert_eq!(pieces.concat(), data[start..start + sizes.iter().sum::<usize>()]);
    }
    let empty = write(&volume, &Bytes::new()).await;
    assert_eq!(read(&client, request(empty, 0, 0)).await.expect("reads it").len(), 0);
    volume.close().await.expect("closes it");
    node.stop().await;
}
