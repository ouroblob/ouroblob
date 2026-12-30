//! Clients that write to a node while things go wrong. What has an ack must be there
//! whatever happens.
#![cfg(compio_sim)]

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use futures_util::stream;
use futures_util::stream::StreamExt;
use grpc_compio::Status;
use grpc_compio::client::Channel;
use ouroblob_integration::ServerProcess;
use ouroblob_meta::MemoryStore;
use ouroblob_proto::Offset;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_client::OuroblobClient;

type Client = OuroblobClient<Channel>;

/// The chunks that have an ack.
#[derive(Clone, Default)]
struct Acked(Rc<RefCell<Vec<(Offset, Bytes)>>>);

impl Acked {
    fn count(&self) -> usize {
        self.0.borrow().len()
    }

    /// Writes random chunks in one stream until it ends.
    async fn write(&self, client: &Client, count: u64) -> Result<(), Status> {
        let chunks: Vec<_> = (0..count).map(|_| chunk()).collect();
        let mut acks = client.write(stream::iter(chunks.clone())).await?.into_inner();
        for chunk in chunks {
            let ack = acks.message().await?.expect("an ack for each chunk");
            self.0.borrow_mut().push((ack.offset.expect("every ack has one"), chunk.data));
        }
        assert_eq!(acks.message().await?, None);
        Ok(())
    }

    /// Reads all chunks.
    async fn check(&self, client: &Client) {
        let chunks = self.0.borrow().clone();
        for (offset, data) in chunks {
            let read = read(client, offset).await;
            assert!(read.as_ref().is_ok_and(|read| *read == data), "{offset:?}: {read:?}");
        }
    }
}

fn chunk() -> WriteRequest {
    let data = Bytes::from(vec![below(256) as u8; below(100_000) as usize]);
    WriteRequest { crc32c: crc32c::crc32c(&data), data, owner: Bytes::from_static(b"owner") }
}

async fn read(client: &Client, offset: Offset) -> Result<Bytes, Status> {
    let request = ReadRequest { offset: Some(offset), ..ReadRequest::default() };
    let pieces: Vec<_> = client.read(request).await?.into_inner().collect().await;
    let pieces: Result<Vec<_>, _> = pieces.into_iter().map(|piece| Ok::<_, Status>(piece?.data)).collect();
    Ok(pieces?.concat().into())
}

#[compio_sim::test]
async fn test_what_has_an_ack_survives_a_power_cut() {
    let node = ServerProcess::spawn(MemoryStore::new(), 2);
    let acked = Acked::default();
    for _ in 0..3 {
        let client = node.client().await;
        acked.check(&client).await;
        let streams: Vec<_> = (0..4)
            .map(|_| {
                let (client, acked) = (client.clone(), acked.clone());
                compio::runtime::spawn(async move { while acked.write(&client, 20).await.is_ok() {} })
            })
            .collect();
        let before = acked.count();
        while acked.count() < before + 10 {
            sleep(Duration::from_micros(below(2000))).await;
        }
        node.cut_power();
        // Nobody tells the clients, and those of the last life must not go on in this one
        drop(streams);
    }
    acked.check(&node.client().await).await;
}
