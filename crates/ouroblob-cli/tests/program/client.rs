use std::hash::BuildHasher;
use std::hash::RandomState;
use std::net::Ipv4Addr;
use std::net::TcpListener;

use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream;
use grpc_compio::Code;
use grpc_compio::client::Channel;
use grpc_compio::codec::Streaming;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;

const DATA: Bytes = Bytes::from_static(b"a chunk");

/// Returns an address that nobody listens on. Nobody can take it before it is used either:
/// each call has another IP address of this machine.
pub fn free_address() -> String {
    let [a, b, c, ..] = RandomState::new().hash_one(0).to_ne_bytes();
    let listener = TcpListener::bind((Ipv4Addr::new(127, a, b, c.clamp(1, 254)), 0)).expect("a free port");
    listener.local_addr().expect("its address").to_string()
}

/// A user of a node.
pub struct Client(OuroblobClient<Channel>);

impl Client {
    pub async fn connect(address: &str) -> Self {
        Self(OuroblobClient::connect(format!("http://{address}")).await.expect("connects"))
    }

    /// Writes a chunk, and leaves the stream open.
    pub async fn write(&self) -> (Offset, Streaming<WriteAck>) {
        let chunk = WriteRequest {
            data: DATA,
            owner: Bytes::new(),
            crc32c: crc32c::crc32c(&DATA),
            sync: false,
            announced: 0,
            frees_space: false,
        };
        let chunks = stream::iter([chunk]).chain(stream::pending());
        let mut acks = self.0.write(chunks).await.expect("starts it").into_inner();
        let ack = acks.message().await.expect("writes it").expect("the stream goes on");
        (ack.offset.expect("every ack has one"), acks)
    }

    /// Checks that a chunk is there.
    pub async fn check(&self, offset: Offset) {
        let crc32c = crc32c::crc32c(&DATA);
        let request = ReadRequest { offset: Some(offset), crc32c, ..ReadRequest::default() };
        let mut pieces = self.0.read(request).await.expect("finds it").into_inner();
        assert_eq!(pieces.message().await.expect("reads it").expect("it isn't empty").data, DATA);
    }
}

/// Checks that a stream ends because the node does.
pub async fn assert_stopped(mut acks: Streaming<WriteAck>) {
    assert_eq!(acks.message().await.expect_err("the node stops").code(), Code::Unavailable);
}
