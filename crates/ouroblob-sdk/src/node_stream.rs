use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use futures_channel::mpsc;
use futures_channel::oneshot;
use futures_util::future::Either;
use futures_util::future::select;
use grpc_compio::Status;
use ouroblob_proto::WriteRequest;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::VolumeId;

use crate::nodes::NodeClient;

/// How long a node may confirm nothing while it has something to do.
const ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// A stream of chunks to one node, which confirms them in the same order. Once it has
/// failed, everything that is not confirmed has failed too.
///
/// When it is dropped, it ends in order if everything is confirmed, and otherwise at
/// once.
#[derive(Debug)]
pub(crate) struct NodeStream {
    node: NodeId,
    requests: mpsc::UnboundedSender<WriteRequest>,
    state: Rc<State>,
    task: Option<JoinHandle<()>>,
}

#[derive(Debug)]
struct State {
    /// Who waits for the chunks that are not confirmed.
    waiting: RefCell<VecDeque<oneshot::Sender<Offset>>>,
    /// When the node has confirmed something, or got something to do again.
    since: Cell<Instant>,
    is_dropped: Cell<bool>,
    failure: RefCell<Option<Status>>,
}

impl NodeStream {
    /// Begins a stream. It is not known yet whether the node can be reached.
    pub(crate) fn open(node: NodeClient) -> Self {
        let state = Rc::new(State {
            waiting: RefCell::default(),
            since: Cell::new(Instant::now()),
            is_dropped: Cell::default(),
            failure: RefCell::default(),
        });
        let (requests, receiver) = mpsc::unbounded();
        let id = node.id;
        let shared = state.clone();
        let task = spawn(async move {
            let acks = pin!(shared.read_acks(&node, receiver));
            let slow = pin!(shared.until_slow());
            let (Either::Left((failure, _)) | Either::Right((failure, _))) = select(acks, slow).await;
            shared.failure.replace(Some(failure));
            shared.waiting.take();
        });
        Self { node: id, requests, state, task: Some(task) }
    }

    pub(crate) fn node(&self) -> NodeId {
        self.node
    }

    /// Returns why it takes no more chunks, if it has failed.
    pub(crate) fn failure(&self) -> Option<Status> {
        self.state.failure.borrow().clone()
    }

    /// Returns how many chunks are not confirmed yet.
    #[allow(dead_code, reason = "what uses it is still to come")]
    pub(crate) fn waiting(&self) -> usize {
        self.state.waiting.borrow().len()
    }

    /// Sends a chunk, and then waits until it is confirmed.
    pub(crate) fn write(
        &self,
        request: WriteRequest,
    ) -> impl Future<Output = Result<Offset, Status>> + use<> {
        let (sender, receiver) = oneshot::channel();
        if self.failure().is_none() {
            let mut waiting = self.state.waiting.borrow_mut();
            if waiting.is_empty() {
                self.state.since.set(Instant::now());
            }
            waiting.push_back(sender);
            // If nobody takes it any more, the stream fails, which tells the one who waits
            let _ = self.requests.unbounded_send(request);
        }
        let state = self.state.clone();
        async move {
            let failure = || state.failure.borrow().clone();
            receiver.await.map_err(|_| failure().unwrap_or_else(|| Status::cancelled("it was dropped")))
        }
    }
}

impl State {
    /// Sends the chunks, and tells those who wait for them. Returns why it has ended.
    async fn read_acks(&self, node: &NodeClient, requests: mpsc::UnboundedReceiver<WriteRequest>) -> Status {
        let mut acks = match node.client.write(requests).await {
            Ok(response) => response.into_inner(),
            Err(status) => return status,
        };
        loop {
            let offset = match acks.message().await {
                Ok(Some(ack)) => ack.offset,
                Ok(None) => return Status::unavailable("the node has ended the stream"),
                Err(status) => return status,
            };
            let waiting = self.waiting.borrow_mut().pop_front();
            let (Some(offset), Some(waiting)) = (offset, waiting) else {
                return Status::internal("the node has confirmed what it didn't get");
            };
            self.since.set(Instant::now());
            // It is fine if nobody waits for it any more
            let _ = waiting.send(Offset {
                shelf: ShelfId::new(offset.shelf),
                volume: VolumeId::new(offset.volume),
                position: offset.position,
            });
        }
    }

    /// Waits until the node has done nothing for too long although it should.
    async fn until_slow(&self) -> Status {
        loop {
            let idle = self.since.get().elapsed();
            let is_busy = self.is_dropped.get() || !self.waiting.borrow().is_empty();
            if is_busy && idle >= ACK_TIMEOUT {
                return Status::deadline_exceeded("the node doesn't answer");
            }
            sleep(if is_busy { ACK_TIMEOUT.saturating_sub(idle) } else { ACK_TIMEOUT }).await;
        }
    }
}

impl Drop for NodeStream {
    fn drop(&mut self) {
        self.state.is_dropped.set(true);
        self.state.since.set(Instant::now());
        // Without requests, the node ends the stream
        self.requests.close_channel();
        let waiting = self.state.waiting.take();
        if let Some(task) = self.task.take()
            && waiting.is_empty()
        {
            task.detach();
        }
    }
}
