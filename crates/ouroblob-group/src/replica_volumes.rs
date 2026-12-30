use std::ops::Range;

use bytes::Bytes;
use bytes::BytesMut;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_proto::replica::VolumeId;
use ouroblob_proto::replica::VolumeReadRequest;
use ouroblob_proto::replica::replica_client::ReplicaClient;

use crate::volume_source::VolumeSource;

/// Reads the volumes of a group from the nodes that have them.
#[derive(Debug)]
pub struct ReplicaVolumes(Vec<Option<(ReplicaClient<Channel>, VolumeId)>>);

impl ReplicaVolumes {
    /// Takes the place of each volume of the group, in the order of their numbers: the
    /// node, and the volume there. There is none if nobody has the volume now.
    pub fn new(places: Vec<Option<(ReplicaClient<Channel>, VolumeId)>>) -> Self {
        Self(places)
    }
}

impl VolumeSource for ReplicaVolumes {
    type Error = Status;

    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, Status> {
        let place = self.0.get(volume).and_then(Option::as_ref);
        let (client, id) = place.ok_or_else(|| Status::not_found("nobody has it"))?;
        let length = range.end.saturating_sub(range.start);
        let request = VolumeReadRequest { id: Some(*id), start: range.start, length };
        let mut pieces = client.volume_read(request).await?.into_inner();
        // A small range comes in one piece, which needs no copy
        let mut all = Bytes::new();
        let mut buf = BytesMut::new();
        while let Some(piece) = pieces.message().await? {
            if crc32c::crc32c(&piece.data) != piece.crc32c {
                return Err(Status::data_loss("a piece doesn't match its CRC"));
            }
            if all.is_empty() && buf.is_empty() {
                all = piece.data;
                continue;
            }
            buf.extend_from_slice(&std::mem::take(&mut all));
            buf.extend_from_slice(&piece.data);
        }
        Ok(if buf.is_empty() { all } else { buf.freeze() })
    }
}
