use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use compio::time::timeout;
use futures_channel::mpsc;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_types::Offset;
use ouroblob_types::crc32c;

use crate::Error;

/// How long a node may take to send the next piece.
const READ_TIMEOUT: Duration = Duration::from_secs(3);

/// Reads some bytes from one copy of a chunk, all of whose data has that CRC. Hands them on piece by piece, and takes
/// those that it has handed on away from `range`.
pub(crate) async fn copy_read(
    client: &OuroblobClient<Channel>,
    offset: Offset,
    crc: u32,
    range: &mut Range<u64>,
    pieces: &mpsc::UnboundedSender<Result<Bytes, Error>>,
) -> Result<(), Status> {
    let (shelf, volume) = (offset.shelf.get(), offset.volume.get());
    let offset = ouroblob_proto::Offset { shelf, volume, position: offset.position };
    let (start, length) = (range.start, range.end - range.start);
    let request = ReadRequest { offset: Some(offset), start, length, crc32c: crc };
    let mut stream = in_time(client.read(request)).await?.into_inner();
    while !range.is_empty() {
        let piece = in_time(stream.message()).await?;
        let piece = piece.ok_or_else(|| Status::data_loss("the node has sent too little"))?;
        let length = piece.data.len() as u64;
        if length == 0 || length > range.end - range.start || crc32c(&piece.data) != piece.crc32c {
            return Err(Status::data_loss("the node has sent something else"));
        }
        range.start += length;
        if pieces.unbounded_send(Ok(piece.data)).is_err() {
            // Nobody wants more
            return Ok(());
        }
    }
    // Everything is there, but this lets the call end in order
    _ = in_time(stream.message()).await;
    Ok(())
}

async fn in_time<T>(answer: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
    let too_slow = |_| Err(Status::deadline_exceeded("the node doesn't answer"));
    timeout(READ_TIMEOUT, answer).await.unwrap_or_else(too_slow)
}
