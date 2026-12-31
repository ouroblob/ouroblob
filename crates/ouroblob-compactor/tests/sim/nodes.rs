use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::StreamExt;
use futures_util::stream;
use futures_util::stream::LocalBoxStream;
use ouroblob_compactor::CopyState;
use ouroblob_compactor::Error;
use ouroblob_compactor::ExpectedCopy;
use ouroblob_compactor::ListedChunk;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKey;
use ouroblob_compactor::VolumeKind;
use ouroblob_compactor::VolumeList;
use ouroblob_compactor::VolumeWriter;
use ouroblob_shelf::DataWriter;
use ouroblob_shelf::ParityWriter;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::node::Node;
use crate::node::Sick;
use crate::node::damaged;
use crate::node::failed;

/// The nodes as they are reached over a network, where each call takes a while.
#[derive(Clone, Debug)]
pub struct RemoteNodes {
    pub nodes: Rc<Vec<Node>>,
    /// How likely it is that a call fails, before or after it was done.
    pub faults: Rc<Cell<f64>>,
    /// What else happens after a call is done.
    pub after: Hook,
    /// Whether it is told by nodes that are sick, and what it writes is on disk.
    pub is_compactor: bool,
    /// How many bytes of chunks a compactor has read from each node, and written to it.
    pub moved: Rc<RefCell<BTreeMap<NodeId, u64>>>,
}

/// Is told the name and the shelf of some calls to nodes when they are done. The answer takes as long as
/// it says.
#[derive(Clone, Default)]
pub struct Hook(Option<Rc<dyn Fn(&'static str, ShelfId) -> Duration>>);

impl Hook {
    pub fn new(hook: impl Fn(&'static str, ShelfId) -> Duration + 'static) -> Self {
        Self(Some(Rc::new(hook)))
    }

    async fn call(&self, call: &'static str, shelf: ShelfId) {
        if let Some(hook) = &self.0 {
            sleep(hook(call, shelf)).await;
        }
    }
}

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

impl RemoteNodes {
    fn at(&self, shelf: ShelfId) -> &Node {
        self.nodes.iter().find(|node| node.shelf_id() == shelf).expect("there is such a shelf")
    }

    /// Returns a node with one of its disks, but not one that it avoids if it has another.
    pub fn node(&self, id: NodeId) -> &Node {
        let mut disks: Vec<_> = self.nodes.iter().filter(|node| node.owner.get() == id).collect();
        if disks.is_empty() {
            // The disk that has its number is in another node now
            return self.at(ShelfId::new(id.get()));
        }
        if disks.iter().any(|disk| !disk.is_avoided.get()) {
            disks.retain(|disk| !disk.is_avoided.get());
        }
        disks[below(disks.len() as u64) as usize]
    }

    /// Waits forever or fails if a node is sick.
    async fn reach(&self, node: &Node, is_write: bool) -> Result<(), Error> {
        match node.sick.get() {
            Sick::Hangs if self.is_compactor => std::future::pending().await,
            Sick::FailsWrites if self.is_compactor && is_write => {
                Err(Error::Node("the disk takes nothing".into()))
            }
            _ => Ok(()),
        }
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
        self.reach(self.at(volume.shelf), false).await?;
        let running = self.at(volume.shelf).running()?;
        let open = running.shelf.volume_open(volume.volume).await.map_err(damaged(volume))?;
        let mut chunks = open.chunks().await;
        let mut listed = Vec::new();
        while let Some(chunk) = chunks.next().await {
            listed.push(match chunk {
                Ok(chunk) => Ok(ListedChunk { offset: chunk.offset, length: chunk.len, owner: chunk.owner }),
                Err(error) => Err(damaged(volume)(error)),
            });
            if chance(self.faults.get()) {
                listed.push(Err(Error::Node("the connection is lost".into())));
                break;
            }
        }
        Ok(listed)
    }
}

/// Writes a volume to a simulated node, as long as the node runs.
#[derive(Debug)]
pub struct RemoteWriter {
    nodes: RemoteNodes,
    volume: VolumeKey,
    writer: Writer,
}

#[derive(Debug)]
enum Writer {
    Data(DataWriter),
    Parity(ParityWriter),
}

impl VolumeWriter for RemoteWriter {
    fn volume(&self) -> VolumeKey {
        self.volume
    }

    async fn chunk_write(&mut self, owner: Bytes, data: Bytes) -> Result<Offset, Error> {
        let Writer::Data(writer) = &mut self.writer else { panic!("it has parity") };
        self.nodes.reach(self.nodes.at(self.volume.shelf), true).await?;
        self.nodes.at(self.volume.shelf).running()?;
        let crc = crc32c::crc32c(&data);
        let written = self.nodes.call(async { writer.write(owner, data, crc).await.map_err(failed) }).await;
        self.nodes.after.call("chunk", self.volume.shelf).await;
        written
    }

    async fn bytes_write(&mut self, data: Bytes) -> Result<(), Error> {
        let Writer::Parity(writer) = &mut self.writer else { panic!("it has chunks") };
        self.nodes.reach(self.nodes.at(self.volume.shelf), true).await?;
        self.nodes.at(self.volume.shelf).running()?;
        self.nodes.call(async { writer.write(&data).await.map_err(failed) }).await
    }

    async fn close(self) -> Result<u64, Error> {
        self.nodes.reach(self.nodes.at(self.volume.shelf), true).await?;
        self.nodes.at(self.volume.shelf).running()?;
        let is_parity = matches!(self.writer, Writer::Parity(_));
        let close = async {
            match self.writer {
                Writer::Data(writer) => writer.close().await.map_err(failed),
                Writer::Parity(writer) => writer.close().await.map_err(failed),
            }
        };
        let closed = self.nodes.call(close).await;
        self.nodes.after.call(if is_parity { "parity_close" } else { "data_close" }, self.volume.shelf).await;
        closed
    }
}

impl Nodes for RemoteNodes {
    type Writer = RemoteWriter;

    async fn volume_list(&self, shelf: ShelfId) -> Result<VolumeList, Error> {
        self.reach(self.at(shelf), false).await?;
        let list = async {
            let node = self.at(shelf);
            let is_closed = node.is_closed.get() && node.running()?.shelf.load().writing == 0;
            Ok(VolumeList { volumes: node.volumes().await?, is_closed })
        };
        let list = self.call(list).await;
        self.after.call("volume_list", shelf).await;
        list
    }

    fn chunk_list(&self, volume: VolumeKey) -> LocalBoxStream<'_, Result<ListedChunk, Error>> {
        let listed = async move {
            let chunks = self.call(self.chunks(volume)).await;
            self.after.call("chunk_list", volume.shelf).await;
            stream::iter(chunks.unwrap_or_else(|error| vec![Err(error)]))
        };
        stream::once(listed).flatten().boxed_local()
    }

    async fn volume_delete(&self, volume: VolumeKey) -> Result<(), Error> {
        self.reach(self.at(volume.shelf), true).await?;
        let delete = async {
            let running = self.at(volume.shelf).running()?;
            running.shelf.volume_delete(volume.volume).await.map_err(failed)
        };
        self.call(delete).await
    }

    async fn chunk_read(&self, offset: Offset, crc32c: u32) -> Result<Bytes, Error> {
        self.reach(self.at(offset.shelf), false).await?;
        let count = |bytes: usize| {
            if self.is_compactor {
                *self.moved.borrow_mut().entry(self.at(offset.shelf).id).or_default() += bytes as u64;
            }
        };
        let read = async {
            let running = self.at(offset.shelf).running()?;
            let volume = running.shelf.volume_open(offset.volume).await.map_err(damaged(offset.into()))?;
            volume.read_expected(offset, crc32c, None).await.map_err(damaged(offset.into()))
        };
        self.call(read).await.inspect(|data| count(data.len()))
    }

    async fn chunk_write(
        &self,
        node: NodeId,
        owner: Bytes,
        data: Bytes,
        frees_space: bool,
    ) -> Result<Offset, Error> {
        self.reach(self.node(node), true).await?;
        if self.is_compactor {
            *self.moved.borrow_mut().entry(node).or_default() += data.len() as u64;
        }
        self.call(self.node(node).write(owner, data, self.is_compactor, frees_space)).await
    }

    async fn volume_create(
        &self,
        node: NodeId,
        kind: VolumeKind,
        _: u64,
        frees_space: bool,
    ) -> Result<RemoteWriter, Error> {
        self.reach(self.node(node), true).await?;
        let create = async {
            let shelf = self.node(node).open_shelf()?.shelf.clone();
            self.node(node).check_room(frees_space).await?;
            let place = shelf.volume_reserve();
            let writer = match kind {
                VolumeKind::Data => Writer::Data(place.data_writer().await.map_err(failed)?),
                VolumeKind::Parity => Writer::Parity(place.parity_writer().await.map_err(failed)?),
            };
            let volume = match &writer {
                Writer::Data(writer) => writer.id(),
                Writer::Parity(writer) => writer.id(),
            };
            let volume = VolumeKey { shelf: shelf.info().id, volume };
            Ok(RemoteWriter { nodes: self.clone(), volume, writer })
        };
        self.call(create).await
    }

    async fn volume_read(&self, volume: VolumeKey, range: Range<u64>) -> Result<Bytes, Error> {
        self.reach(self.at(volume.shelf), false).await?;
        let read = async {
            let running = self.at(volume.shelf).running()?;
            let raw = running.shelf.volume_open_raw(volume.volume).await.map_err(damaged(volume))?;
            raw.read(range).await.map_err(damaged(volume))
        };
        self.call(read).await
    }

    async fn clock(&self, node: NodeId) -> Result<u64, Error> {
        let node = self.node(node);
        self.reach(node, false).await?;
        self.call(async { Ok(node.clock_ms()) }).await
    }

    async fn chunk_check(&self, shelf: ShelfId, copies: &[ExpectedCopy]) -> Result<Vec<CopyState>, Error> {
        self.reach(self.at(shelf), false).await?;
        let check = async {
            let running = self.at(shelf).running()?;
            let mut states = vec![CopyState::NotChecked; copies.len()];
            if self.at(shelf).sick.get() == Sick::HasJustStarted {
                return Ok(states);
            }
            // It may stop early
            let count = if chance(0.1) { 1 + below(copies.len() as u64) as usize } else { copies.len() };
            for (state, copy) in states.iter_mut().zip(copies).take(count) {
                let read = async {
                    match running.shelf.volume_open_raw(copy.offset.volume).await {
                        Ok(volume) => volume.check_header(copy.offset.position, copy.crc32c).await,
                        Err(ouroblob_shelf::Error::NotClosed { .. }) => {
                            let volume = running.shelf.volume_open(copy.offset.volume).await?;
                            volume.read_expected(copy.offset, copy.crc32c, Some(0..0)).await.map(|_| ())
                        }
                        Err(error) => Err(error),
                    }
                };
                use ouroblob_shelf::Error::*;
                *state = match read.await {
                    Ok(_) => CopyState::Same,
                    Err(OtherChunk { .. }) => CopyState::Other,
                    Err(Damaged { .. } | Invalid { .. }) => CopyState::Damaged,
                    Err(NoVolume { .. } | NoChunk { .. }) => CopyState::Missing,
                    Err(Newer { .. }) => CopyState::NotChecked,
                    Err(_) => CopyState::Unreadable,
                };
            }
            Ok(states)
        };
        let states = self.call(check).await;
        self.after.call("chunk_check", shelf).await;
        states
    }
}
