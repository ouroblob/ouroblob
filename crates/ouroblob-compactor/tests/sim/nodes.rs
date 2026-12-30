use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::StreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_compactor::Error;
use ouroblob_compactor::ListedChunk;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeInfo;
use ouroblob_compactor::VolumeKey;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::node::Node;
use crate::node::failed;

/// The nodes as they are reached over a network, where each call takes a while.
#[derive(Clone, Debug)]
pub struct RemoteNodes {
    pub nodes: Rc<Vec<Node>>,
    /// How likely it is that a call fails, before or after it was done.
    pub faults: Rc<Cell<f64>>,
}

impl RemoteNodes {
    fn at(&self, shelf: ShelfId) -> &Node {
        self.nodes.iter().find(|node| node.shelf_id() == shelf).expect("there is such a shelf")
    }

    pub fn node(&self, id: NodeId) -> &Node {
        self.nodes.iter().find(|node| node.id == id).expect("there is such a node")
    }

    async fn call<T>(&self, call: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        self.travel("the call").await?;
        let answer = call.await?;
        self.travel("the answer").await?;
        Ok(answer)
    }

    async fn travel(&self, what: &str) -> Result<(), Error> {
        sleep(Duration::from_micros(below(5000))).await;
        if chance(self.faults.get()) { Err(Error::Node(format!("{what} got lost"))) } else { Ok(()) }
    }

    async fn chunks(&self, volume: VolumeKey) -> Result<Vec<Result<ListedChunk, Error>>, Error> {
        let running = self.at(volume.shelf).running()?;
        let open = running.shelf.volume_open(volume.volume).await.map_err(failed)?;
        let mut chunks = open.chunks().await;
        let mut listed = Vec::new();
        while let Some(chunk) = chunks.next().await {
            listed.push(match chunk {
                Ok(chunk) => Ok(ListedChunk { offset: chunk.offset, length: chunk.len, owner: chunk.owner }),
                Err(error) => Err(Error::Damaged { volume, reason: error.to_string() }),
            });
            if chance(self.faults.get()) {
                listed.push(Err(Error::Node("the connection is lost".into())));
                break;
            }
        }
        Ok(listed)
    }
}

impl Nodes for RemoteNodes {
    async fn volume_list(&self, shelf: ShelfId) -> Result<Vec<VolumeInfo>, Error> {
        self.call(self.at(shelf).volumes()).await
    }

    fn chunk_list(&self, volume: VolumeKey) -> LocalBoxStream<'_, Result<ListedChunk, Error>> {
        let listed = async move {
            let chunks = self.call(self.chunks(volume)).await;
            stream::iter(chunks.unwrap_or_else(|error| vec![Err(error)]))
        };
        stream::once(listed).flatten().boxed_local()
    }

    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error> {
        let delete = async {
            let running = self.at(volume.shelf).running()?;
            running.shelf.volume_delete(volume.volume).await.map_err(failed)
        };
        self.call(delete).await
    }

    async fn chunk_read(&self, offset: Offset) -> Result<Bytes, Error> {
        let read = async {
            let running = self.at(offset.shelf).running()?;
            let volume = running.shelf.volume_open(offset.volume).await.map_err(failed)?;
            volume.read(offset).await.map_err(failed)
        };
        self.call(read).await
    }

    async fn chunk_write(&self, node: NodeId, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        self.call(self.node(node).write(owner, data)).await
    }
}
