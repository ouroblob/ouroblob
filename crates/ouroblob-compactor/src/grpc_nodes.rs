//! The nodes as they are reached over the network.

use std::cell::RefCell;
use std::collections::HashMap;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use bytes::BytesMut;
use compio::time::timeout;
use futures_channel::mpsc;
use futures_util::SinkExt;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_meta::Cluster;
use ouroblob_meta::NodeRecord;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;
use ouroblob_proto::replica;
use ouroblob_proto::replica::VolumeWriteRequest;
use ouroblob_proto::replica::VolumeWriteResponse;
use ouroblob_proto::replica::VolumeWriteStart;
use ouroblob_proto::replica::WriteBytes;
use ouroblob_proto::replica::WriteChunk;
use ouroblob_proto::replica::chunk::Result as Found;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_proto::replica::volume_write_request::Part;
use ouroblob_proto::replica::volume_write_response::Part as Answer;
use ouroblob_trust::Trust;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;
use ouroblob_types::crc32c;

use crate::CopyState;
use crate::Error;
use crate::ExpectedCopy;
use crate::ListedChunk;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::VolumeList;
use crate::VolumeWriter;

/// The nodes of the cluster, over the network.
#[derive(Debug)]
pub struct GrpcNodes<K> {
    clients: NodeClients<K>,
}

impl<K: Cluster> GrpcNodes<K> {
    /// Makes one that connects to a node when it is needed first.
    pub fn new(cluster: K) -> Self {
        Self { clients: NodeClients::new(cluster) }
    }

    /// Proves to the nodes that it belongs to the cluster, and has them prove it, too.
    pub fn with_trust(self, trust: Trust) -> Self {
        Self { clients: NodeClients { trust, ..self.clients } }
    }
}

impl<K: Cluster> Nodes for GrpcNodes<K> {
    type Writer = GrpcWriter;

    async fn volume_list(&self, shelf: ShelfId) -> Result<VolumeList, Error> {
        // Any volume of the shelf will do to find it
        let client = self.clients.replica_of(VolumeKey { shelf, volume: VolumeId::new(0) }).await?;
        let request = replica::VolumeListRequest { shelf: shelf.get() };
        let mut listed = in_time(client.volume_list(request)).await?.into_inner();
        let (mut volumes, mut is_closed) = (Vec::new(), false);
        while let Some(volume) = in_time(listed.message()).await? {
            is_closed |= volume.shelf_closed;
            let Some(id) = volume.id.filter(|id| id.shelf == shelf.get()) else { continue };
            // A kind that isn't known here is of a newer version, or the volume can't be read. It is
            // there, and must never be deleted
            let (is_known, kind) = match volume.kind() {
                replica::VolumeKind::Data => (true, VolumeKind::Data),
                replica::VolumeKind::Parity => (true, VolumeKind::Parity),
                replica::VolumeKind::Unset => (false, VolumeKind::Data),
            };
            volumes.push(VolumeInfo {
                key: VolumeKey { shelf, volume: VolumeId::new(id.volume) },
                kind,
                length: volume.length,
                closed_ms: (is_known && volume.closed).then_some(volume.closed_ms),
                is_abandoned: volume.abandoned,
            });
        }
        Ok(VolumeList { volumes, is_closed })
    }

    fn chunk_list(&self, volume: VolumeKey) -> LocalBoxStream<'_, Result<ListedChunk, Error>> {
        // Returns the next chunk and the rest, or nothing after the last one or an error of the
        // node
        let next = move |chunks: Option<Streaming<replica::Chunk>>| async move {
            let mut chunks = chunks?;
            let chunk = match in_volume(volume, chunks.message()).await {
                Ok(chunk) => chunk?,
                Err(error) => return Some((Err(error), None)),
            };
            let chunk = match chunk.result {
                Some(Found::Chunk(chunk)) => {
                    let VolumeKey { shelf, volume } = volume;
                    let offset = Offset { shelf, volume, position: chunk.position };
                    Ok(ListedChunk { offset, length: chunk.length.into(), owner: chunk.owner })
                }
                Some(Found::Damaged(reason)) => Err(Error::Damaged { volume, reason }),
                None => Err(Error::Unknown {
                    volume,
                    reason: "its node doesn't know a chunk either, or says it in a new way".to_owned(),
                }),
            };
            Some((chunk, Some(chunks)))
        };
        let chunks = async move {
            let request = replica::ChunkListRequest { id: Some(volume_id(volume)) };
            let client = self.clients.replica_of(volume).await?;
            let chunks = in_volume(volume, client.chunk_list(request)).await?.into_inner();
            Ok::<_, Error>(stream::unfold(Some(chunks), next))
        };
        stream::once(chunks).try_flatten().boxed_local()
    }

    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error> {
        let request = replica::VolumeDeleteRequest { id: Some(volume_id(volume)) };
        in_time(self.clients.replica_of(volume).await?.volume_delete(request)).await?;
        Ok(())
    }

    async fn chunk_read(&self, offset: Offset, crc32c: u32) -> Result<Bytes, Error> {
        let volume = VolumeKey::from(offset);
        let client = self.clients.users(self.clients.owner(volume).await?).await?;
        let replica::VolumeId { shelf, volume: id } = volume_id(volume);
        let offset = ouroblob_proto::Offset { shelf, volume: id, position: offset.position };
        let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
        let mut pieces = in_volume(volume, client.read(request)).await?.into_inner();
        let mut data = BytesMut::new();
        while let Some(piece) = in_volume(volume, pieces.message()).await? {
            if ouroblob_types::crc32c(&piece.data) != piece.crc32c {
                return Err(Error::Node("it has sent something else than it has read".to_owned()));
            }
            data.extend_from_slice(&piece.data);
        }
        Ok(data.freeze())
    }

    async fn chunk_write(
        &self,
        node: NodeId,
        owner: Bytes,
        data: Bytes,
        frees_space: bool,
    ) -> Result<Offset, Error> {
        let client = self.clients.users(node).await?;
        // It may take the place of one that is on disk
        let request =
            WriteRequest { crc32c: crc32c(&data), data, owner, sync: true, announced: 0, frees_space };
        let mut acks = in_time(client.write(stream::iter([request]))).await?.into_inner();
        let ack = in_time(acks.message()).await?.and_then(|ack| ack.offset);
        let offset = ack.ok_or_else(|| Error::Node("it hasn't confirmed a chunk".to_owned()))?;
        // Lets the call end in order. The chunk is there, whatever happens now
        _ = in_time(acks.message()).await;
        Ok(Offset {
            shelf: ShelfId::new(offset.shelf),
            volume: VolumeId::new(offset.volume),
            position: offset.position,
        })
    }

    async fn volume_create(
        &self,
        node: NodeId,
        kind: VolumeKind,
        length: u64,
        frees_space: bool,
    ) -> Result<GrpcWriter, Error> {
        GrpcWriter::start(self.clients.replica(node).await?, kind, length, frees_space).await
    }

    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error> {
        let (start, length) = (range.start, range.end.saturating_sub(range.start));
        let request = replica::VolumeReadRequest { id: Some(volume_id(volume)), start, length };
        let mut pieces = in_volume(volume, self.clients.replica_of(volume).await?.volume_read(request))
            .await?
            .into_inner();
        let mut data = BytesMut::new();
        while let Some(piece) = in_volume(volume, pieces.message()).await? {
            if crc32c(&piece.data) != piece.crc32c {
                return Err(Error::Node("it has sent something else than it has read".to_owned()));
            }
            data.extend_from_slice(&piece.data);
        }
        if data.len() as u64 != length {
            return Err(Error::Node("it has sent less than it should".to_owned()));
        }
        Ok(data.freeze())
    }

    async fn clock(&self, node: NodeId) -> Result<u64, Error> {
        let client = self.clients.replica(node).await?;
        Ok(in_time(client.clock(replica::ClockRequest {})).await?.into_inner().now_ms)
    }

    async fn chunk_check(&self, shelf: ShelfId, copies: &[ExpectedCopy]) -> Result<Vec<CopyState>, Error> {
        let chunk = |copy: &ExpectedCopy| replica::ExpectedChunk {
            volume: copy.offset.volume.get(),
            position: copy.offset.position,
            crc32c: copy.crc32c,
        };
        let request =
            replica::ChunkCheckRequest { shelf: shelf.get(), chunks: copies.iter().map(chunk).collect() };
        let client = self.clients.replica_of(VolumeKey { shelf, volume: VolumeId::new(0) }).await?;
        let check = async {
            match client.chunk_check(request).await {
                // It has just started and doesn't have the shelf yet, or it is an older version
                Err(status) if [Code::FailedPrecondition, Code::Unimplemented].contains(&status.code()) => {
                    Ok(vec![CopyState::NotChecked; copies.len()])
                }
                answer => Ok(answer?.into_inner().states().map(CopyState::from).collect()),
            }
        };
        let states: Vec<_> = in_time(check).await?;
        if states.len() != copies.len() {
            return Err(Error::Node("it has compared something else".to_owned()));
        }
        Ok(states)
    }
}

impl From<replica::ChunkState> for CopyState {
    fn from(state: replica::ChunkState) -> Self {
        match state {
            replica::ChunkState::NotChecked => Self::NotChecked,
            replica::ChunkState::Same => Self::Same,
            replica::ChunkState::Damaged => Self::Damaged,
            replica::ChunkState::Other => Self::Other,
            replica::ChunkState::Missing => Self::Missing,
            replica::ChunkState::Unreadable => Self::Unreadable,
        }
    }
}

fn volume_id(volume: VolumeKey) -> replica::VolumeId {
    replica::VolumeId { shelf: volume.shelf.get(), volume: volume.volume.get() }
}

/// How many messages may wait to be sent.
const WAITING: usize = 2;

/// Writes a volume to a node.
#[derive(Debug)]
pub struct GrpcWriter {
    parts: mpsc::Sender<VolumeWriteRequest>,
    answers: Streaming<VolumeWriteResponse>,
    volume: VolumeKey,
}

impl GrpcWriter {
    pub(crate) async fn start(
        client: ReplicaClient<Channel>,
        kind: VolumeKind,
        length: u64,
        frees_space: bool,
    ) -> Result<Self, Error> {
        let kind = match kind {
            VolumeKind::Data => replica::VolumeKind::Data,
            VolumeKind::Parity => replica::VolumeKind::Parity,
        };
        let start = VolumeWriteStart { kind: kind.into(), length, avoid_shelves: Vec::new(), frees_space };
        let (parts, receiver) = mpsc::channel(WAITING);
        let answers = in_time(client.volume_write(receiver)).await?.into_inner();
        // Known once the node has answered
        let volume = VolumeKey { shelf: ShelfId::new(0), volume: VolumeId::new(0) };
        let mut writer = Self { parts, answers, volume };
        writer.send(Part::Start(start)).await?;
        let Answer::Start(id) = writer.answer().await? else { return Err(unexpected()) };
        writer.volume = VolumeKey { shelf: ShelfId::new(id.shelf), volume: VolumeId::new(id.volume) };
        Ok(writer)
    }

    async fn send(&mut self, part: Part) -> Result<(), Error> {
        let request = VolumeWriteRequest { part: Some(part) };
        let sent =
            async { self.parts.send(request).await.map_err(|_| Status::cancelled("it takes no more")) };
        match in_time(sent).await {
            Ok(()) => Ok(()),
            // The node may have said why
            Err(error) => match in_time(self.answers.message()).await {
                Err(reason) => Err(reason),
                Ok(_) => Err(error),
            },
        }
    }

    async fn answer(&mut self) -> Result<Answer, Error> {
        in_time(self.answers.message()).await?.and_then(|answer| answer.part).ok_or_else(unexpected)
    }
}

impl VolumeWriter for GrpcWriter {
    fn volume(&self) -> VolumeKey {
        self.volume
    }

    async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        let crc32c = crc32c(&data);
        self.send(Part::Chunk(WriteChunk { owner, data, crc32c })).await?;
        let Answer::Position(position) = self.answer().await? else { return Err(unexpected()) };
        let VolumeKey { shelf, volume } = self.volume;
        Ok(Offset { shelf, volume, position })
    }

    async fn bytes_write(&mut self, data: Bytes) -> Result<(), Error> {
        self.send(Part::Bytes(WriteBytes { crc32c: crc32c(&data), data })).await
    }

    async fn close(mut self) -> Result<u64, Error> {
        self.send(Part::End(replica::VolumeWriteEnd {})).await?;
        let Answer::ClosedLength(length) = self.answer().await? else { return Err(unexpected()) };
        Ok(length)
    }
}

fn unexpected() -> Error {
    Error::Node("it has answered something else than it should".to_owned())
}

/// How long a node may take for the next message.
const PATIENCE: Duration = Duration::from_secs(60);
/// How long a node may take to accept a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Finds nodes, and keeps a connection to each address that was used.
#[derive(Debug)]
pub(crate) struct NodeClients<K> {
    cluster: K,
    channels: RefCell<HashMap<String, Channel>>,
    trust: Trust,
}

impl<K: Cluster> NodeClients<K> {
    pub(crate) fn new(cluster: K) -> Self {
        Self { cluster, channels: RefCell::default(), trust: Trust::default() }
    }

    /// Returns a client of what a node does for users.
    pub(crate) async fn users(&self, node: NodeId) -> Result<OuroblobClient<Channel>, Error> {
        let channel = self.channel(&self.record(node).await?.data_address)?;
        Ok(OuroblobClient::new(channel).max_decoding_message_size(MAX_MESSAGE))
    }

    /// Returns a client of what the node with a volume does for others.
    pub(crate) async fn replica_of(&self, volume: VolumeKey) -> Result<ReplicaClient<Channel>, Error> {
        self.replica(self.owner(volume).await?).await
    }

    /// Returns a client of what a node does for others.
    pub(crate) async fn replica(&self, node: NodeId) -> Result<ReplicaClient<Channel>, Error> {
        let channel = self.channel(&self.record(node).await?.replica_address)?;
        let channel = channel.interceptor(self.trust.caller(node));
        Ok(ReplicaClient::new(channel).max_decoding_message_size(MAX_MESSAGE))
    }

    async fn owner(&self, volume: VolumeKey) -> Result<NodeId, Error> {
        let owner = self.cluster.shelf_owner(volume.shelf).await.map_err(Error::Cluster)?;
        owner.ok_or(Error::Away(volume))
    }

    async fn record(&self, id: NodeId) -> Result<NodeRecord, Error> {
        let nodes = self.cluster.node_list().await.map_err(Error::Cluster)?;
        let node = nodes.into_iter().find(|node| node.id == id);
        node.map(|node| node.record).ok_or_else(|| Error::Node(format!("node {id} doesn't run")))
    }

    fn channel(&self, address: &str) -> Result<Channel, Error> {
        let mut channels = self.channels.borrow_mut();
        if let Some(channel) = channels.get(address) {
            return Ok(channel.clone());
        }
        let endpoint = self
            .trust
            .endpoint(address)
            .map_err(|error| Error::Node(format!("wrong address {address:?}: {error}")))?;
        let channel = endpoint.connect_timeout(CONNECT_TIMEOUT).max_frame_size(MAX_FRAME).connect_lazy();
        channels.insert(address.to_owned(), channel.clone());
        Ok(channel)
    }
}

/// Waits for the next message of a node, but not forever.
pub(crate) async fn in_time<T>(answer: impl Future<Output = Result<T, Status>>) -> Result<T, Error> {
    let too_slow = |_| Err(Status::deadline_exceeded("no answer"));
    let answer = timeout(PATIENCE, answer).await.unwrap_or_else(too_slow);
    answer.map_err(|status| Error::Node(status.to_string()))
}

/// Like [`in_time`], but tells when a volume, or what should be in it, isn't what it was. To
/// try again doesn't help then.
pub(crate) async fn in_volume<T>(
    volume: VolumeKey,
    answer: impl Future<Output = Result<T, Status>>,
) -> Result<T, Error> {
    let too_slow = |_| Err(Status::deadline_exceeded("no answer"));
    timeout(PATIENCE, answer).await.unwrap_or_else(too_slow).map_err(|status| match status.code() {
        Code::DataLoss | Code::NotFound => Error::Damaged { volume, reason: status.to_string() },
        Code::Unimplemented => Error::Unknown { volume, reason: status.to_string() },
        _ => Error::Node(status.to_string()),
    })
}
