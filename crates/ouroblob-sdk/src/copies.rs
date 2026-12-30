use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::timeout;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use grpc_compio::Code;
use grpc_compio::Status;
use ouroblob_meta::Cluster;
use ouroblob_proto::WriteRequest;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;

use crate::Error;
use crate::health::Health;
use crate::node_stream::NodeStream;
use crate::nodes::Nodes;

/// How long after a majority the other nodes count as late.
const LATE: Duration = Duration::from_secs(1);
/// With so many chunks to do, a node is too far behind the others.
const MAX_BEHIND: usize = 16;

/// Writes several copies of chunks, each to another node. It goes on with the same
/// nodes until one fails.
#[derive(Debug)]
pub(crate) struct Copies<K> {
    nodes: Rc<Nodes<K>>,
    count: usize,
    /// They have numbers, as there can be another one to the same node later.
    streams: RefCell<Vec<(u64, NodeStream)>>,
    last_number: Cell<u64>,
}

impl<K: Cluster> Copies<K> {
    pub(crate) fn new(nodes: Rc<Nodes<K>>, count: usize) -> Self {
        Self { nodes, count, streams: RefCell::default(), last_number: Cell::default() }
    }

    /// Writes a chunk. Adds the places of the copies to `offsets` as they are confirmed,
    /// and says in `stored` when a majority of the nodes has it, or that it fails.
    ///
    /// Before that, each node that fails is replaced by another one, if there is one. Then
    /// it goes on until all copies are there, but replaces only one more node: one that
    /// fails, or that takes much longer than the majority.
    pub(crate) async fn write(
        &self,
        request: WriteRequest,
        offsets: &RefCell<Vec<Offset>>,
        stored: oneshot::Sender<Result<(), Error>>,
    ) {
        if let Err(error) = self.nodes.refresh().await {
            return drop(stored.send(Err(error.into())));
        }
        let needed = self.count / 2 + 1;
        let confirmed = || offsets.borrow().len();
        // The nodes that were tried, and the streams that haven't answered yet
        let (mut used, mut waiting) = (Vec::new(), Vec::new());
        let mut writes = FuturesUnordered::new();
        let mut reason = None;
        let mut stored = Some(stored);
        let mut has_spare = true;
        loop {
            while confirmed() + waiting.len() < self.count && (stored.is_some() || has_spare) {
                has_spare = stored.is_some();
                let is_needed = confirmed() + waiting.len() < needed;
                let Some((number, write)) = self.write_to_other(&mut used, is_needed, &request) else {
                    break;
                };
                waiting.push(number);
                writes.push(async move { (number, write.await) });
            }
            let next = if stored.is_some() || !has_spare {
                writes.next().await
            } else {
                match timeout(LATE, writes.next()).await {
                    Ok(next) => next,
                    Err(_) => {
                        // It may still answer, if no other one can take its place
                        has_spare = self.replace_late(&waiting, &used);
                        continue;
                    }
                }
            };
            let Some((number, result)) = next else { break };
            waiting.retain(|other| *other != number);
            match result {
                Ok(offset) => offsets.borrow_mut().push(offset),
                Err(status) => reason = Some(status),
            }
            if confirmed() >= needed
                && let Some(stored) = stored.take()
            {
                // It is fine if nobody waits for it any more
                _ = stored.send(Ok(()));
            }
        }
        if let Some(stored) = stored {
            _ = stored.send(Err(Error::NotStored { confirmed: confirmed(), needed, reason }));
        }
    }

    /// Sends the chunk to a node that isn't in `used`, and adds it there. Unless it is
    /// needed, that is none of which one can expect no answer.
    fn write_to_other(
        &self,
        used: &mut Vec<NodeId>,
        is_needed: bool,
        request: &WriteRequest,
    ) -> Option<(u64, impl Future<Output = Result<Offset, Status>> + use<K>)> {
        self.drop_failed();
        let mut streams = self.streams.borrow_mut();
        let open = streams.iter().position(|(_, stream)| !used.contains(&stream.node()));
        let index = match open {
            Some(index) => index,
            None => {
                let node = self.nodes.pick(used)?;
                if !is_needed && self.nodes.health(node.id) == Health::Silent {
                    return None;
                }
                self.last_number.set(self.last_number.get() + 1);
                streams.push((self.last_number.get(), NodeStream::open(node)));
                streams.len() - 1
            }
        };
        let (number, stream) = &streams[index];
        used.push(stream.node());
        Some((*number, stream.write(request.clone())))
    }

    /// Lets go of the streams that have failed, or are far behind the others.
    fn drop_failed(&self) {
        self.streams.borrow_mut().retain(|(_, stream)| {
            let health = match stream.failure() {
                Some(failure) if failure.code() == Code::DeadlineExceeded => Health::Silent,
                Some(_) => Health::Failed,
                None if stream.waiting() >= MAX_BEHIND => Health::Silent,
                None => return true,
            };
            self.nodes.note(stream.node(), health);
            false
        });
    }

    /// Notes that streams take too long. Lets go of them and returns true if there is another
    /// node that does better: their writes fail now, so it can replace them.
    fn replace_late(&self, numbers: &[u64], used: &[NodeId]) -> bool {
        let mut streams = self.streams.borrow_mut();
        for (_, stream) in streams.iter().filter(|(number, _)| numbers.contains(number)) {
            self.nodes.note_late(stream.node());
        }
        let has_other = self.nodes.pick(used).is_some_and(|node| self.nodes.health(node.id) == Health::Good);
        if has_other {
            streams.retain(|(number, _)| !numbers.contains(number));
        }
        has_other
    }
}
