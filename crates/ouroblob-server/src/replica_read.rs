use std::iter;
use std::ops::Range;
use std::rc::Rc;

use futures_util::stream;
use futures_util::stream::Stream;
use futures_util::stream::StreamExt;
use grpc_compio::Status;
use ouroblob_proto::replica::VolumeReadResponse;
use ouroblob_shelf::RawVolume;

use crate::replica_service::status;

/// The most bytes that a message has. It is a multiple of what a volume checks at once.
const PIECE: u64 = 1 << 20;
/// How many pieces are read at the same time.
const READS: usize = 4;

/// Reads a range of a volume in pieces, each with its CRC.
pub(crate) fn read(
    volume: RawVolume,
    range: Range<u64>,
) -> impl Stream<Item = Result<VolumeReadResponse, Status>> {
    let volume = Rc::new(volume);
    let read = move |piece| {
        let volume = volume.clone();
        async move {
            let data = volume.read(piece).await.map_err(|error| status(&error))?;
            Ok(VolumeReadResponse { crc32c: crc32c::crc32c(&data), data })
        }
    };
    stream::iter(pieces(range)).map(read).buffered(READS)
}

/// Cuts a range where a multiple of a piece ends, so that nothing is read twice.
fn pieces(Range { mut start, end }: Range<u64>) -> impl Iterator<Item = Range<u64>> {
    iter::from_fn(move || {
        let from = start;
        start = (from / PIECE + 1).saturating_mul(PIECE).min(end);
        (from < end).then_some(from..start)
    })
}
