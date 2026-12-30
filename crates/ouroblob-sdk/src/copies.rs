use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::time::timeout;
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

/// How long the other nodes may take once a majority has confirmed a chunk.
const GRACE: Duration = Duration::from_secs(1);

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

    /// Writes a chunk, and returns where its copies are: on a majority of the nodes at
    /// least. A node that fails, or takes much longer than the majority, is replaced
    /// by another one, if there is one.
    pub(crate) async fn write(&self, request: WriteRequest) -> Result<Vec<Offset>, Error> {
        self.nodes.refresh().await?;
        let needed = self.count / 2 + 1;
        // The nodes that were tried, and the streams that haven't answered yet
        let (mut used, mut waiting) = (Vec::new(), Vec::new());
        let mut writes = FuturesUnordered::new();
        let mut offsets = Vec::with_capacity(self.count);
        let mut reason = None;
        let mut deadline = Instant::now();
        let mut was_late = false;
        loop {
            while offsets.len() + waiting.len() < self.count {
                let is_needed = offsets.len() + waiting.len() < needed;
                let Some((number, write)) = self.write_to_other(&mut used, is_needed, &request) else {
                    break;
                };
                waiting.push(number);
                writes.push(async move { (number, write.await) });
            }
            let next = if offsets.len() < needed {
                writes.next().await
            } else {
                let left = deadline.saturating_duration_since(Instant::now());
                match timeout(left, writes.next()).await {
                    Ok(next) => next,
                    Err(_) if was_late => None,
                    Err(_) => {
                        // Their writes fail now, so others replace them
                        self.drop_late(&waiting);
                        was_late = true;
                        deadline = Instant::now() + GRACE;
                        continue;
                    }
                }
            };
            let Some((number, result)) = next else { break };
            waiting.retain(|other| *other != number);
            match result {
                Ok(offset) => offsets.push(offset),
                Err(status) => reason = Some(status),
            }
            if offsets.len() == needed && !was_late {
                deadline = Instant::now() + GRACE;
            }
        }
        let confirmed = offsets.len();
        if confirmed >= needed { Ok(offsets) } else { Err(Error::NotStored { confirmed, needed, reason }) }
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

    /// Lets go of the streams that have failed.
    fn drop_failed(&self) {
        self.streams.borrow_mut().retain(|(_, stream)| {
            let Some(failure) = stream.failure() else { return true };
            let is_silent = failure.code() == Code::DeadlineExceeded;
            self.nodes.note(stream.node(), if is_silent { Health::Silent } else { Health::Failed });
            false
        });
    }

    /// Lets go of streams that take too long.
    fn drop_late(&self, numbers: &[u64]) {
        self.streams.borrow_mut().retain(|(number, stream)| {
            let is_late = numbers.contains(number);
            if is_late {
                self.nodes.note(stream.node(), Health::Silent);
            }
            !is_late
        });
    }
}
