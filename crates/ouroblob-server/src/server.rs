use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedReceiver;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::join3;
use futures_util::future::select;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_meta::Meta;
use ouroblob_node::Ctl;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_server::OuroblobServer;
use ouroblob_types::Disk;

use crate::Error;
use crate::ServerOptions;
use crate::replica_slot::ReplicaSlot;
use crate::replica_slots;
use crate::replica_slots::ReplicaSlots;
use crate::service::Service;
use crate::slot::DataSlot;
use crate::slot_writer::VolumeRequest;

/// How long the calls have to end when the node stops, and then the volumes to be
/// closed.
const GRACE: Duration = Duration::from_secs(10);
/// How long a client may be silent before it is asked whether it is still there.
const KEEPALIVE: Duration = Duration::from_secs(60);

/// The data slots of a node. Each is a thread that accepts connections of its own,
/// and serves all calls on them.
#[derive(Debug)]
#[must_use = "it stops when it is dropped"]
pub struct Server {
    slots: SlotsHandle<DataSlot>,
    requests: UnboundedReceiver<VolumeRequest>,
    count: u32,
    address: SocketAddr,
    /// None if it doesn't serve other nodes.
    replicas: Option<ReplicaSlots>,
}

impl Server {
    /// Starts the slots, and returns once all of them listen. They have no shelves
    /// until [`run`](Self::run) gives them some.
    ///
    /// # Errors
    ///
    /// When the address can't be used, or a thread can't be started.
    pub async fn start(options: ServerOptions) -> Result<Self, Error> {
        let (node, requests) = mpsc::unbounded();
        let slots = Slots::new("data", options.slots.get())
            .mailbox(move |slot| {
                let data = DataSlot::new(node.clone(), options.sync);
                slot.spawn(data.writer.clone().close_old());
                slot.spawn(data.writer.clone().flush());
                data
            })
            .add_server(move |slot| {
                let service = OuroblobServer::new(Service::new(slot)).max_decoding_message_size(MAX_MESSAGE);
                grpc_compio::server::Server::builder()
                    .listen(options.listen)
                    .http2_keepalive_interval(KEEPALIVE)
                    .max_frame_size(MAX_FRAME)
                    .add_service(service)
            })
            .serve();
        slots.ready().await?;
        let replicas = match options.internal_listen {
            Some(listen) => Some(ReplicaSlots::start(listen, KEEPALIVE).await?),
            None => None,
        };
        let address = *slots.local_addrs().first().expect("it has a server");
        let count = u32::try_from(options.slots.get()).expect("there can't be so many threads");
        Ok(Self { slots, requests, count, address, replicas })
    }

    /// Returns where it listens for clients.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Returns where it listens for other nodes, if it does.
    pub fn internal_address(&self) -> Option<SocketAddr> {
        self.replicas.as_ref().map(|replicas| replicas.address)
    }

    /// Gives the slots what they need of the node, for as long as they run. Returns why
    /// they have stopped.
    pub async fn run<M: Meta>(&mut self, ctl: &Ctl<M>) -> Error {
        match self.until_ended(ctl).await {
            Ok(()) => Error::Ended,
            Err(error) => error,
        }
    }

    /// Accepts nothing new, and returns once the slots have ended. The calls have up to
    /// 10 seconds for that, and may need the node until then.
    ///
    /// # Errors
    ///
    /// When a slot has failed.
    pub async fn stop<M: Meta>(mut self, ctl: &Ctl<M>) -> Result<(), Error> {
        self.slots.shutdown_with_grace(GRACE);
        if let Some(replicas) = &self.replicas {
            replicas.handle.shutdown_with_grace(GRACE);
        }
        self.until_ended(ctl).await
    }

    /// Tells the slots which shelves there are and gives them volumes, until they have
    /// ended.
    async fn until_ended<M: Meta>(&mut self, ctl: &Ctl<M>) -> Result<(), Error> {
        let data = (0..self.count).map(|slot| self.slots.mailbox(slot));
        let boxes: Vec<_> = data.chain(self.replicas.as_ref().map(ReplicaSlots::mailbox)).collect();
        let tell = async {
            loop {
                let shelves = ctl.shelves();
                // One that has stopped needs none
                join_all(boxes.iter().map(|slot| slot.mail(shelves.clone()))).await;
                ctl.shelves_changed().await;
            }
        };
        let answer = self.requests.by_ref().for_each(async |request: VolumeRequest| {
            let reservation = ctl.reserve(Disk::Ssd).or_else(|_| ctl.reserve(Disk::Hdd));
            // Nobody may need it any more
            let _ = request.send(reservation);
        });
        let (replicas, places) = match &mut self.replicas {
            Some(replicas) => (Some(&mut replicas.handle), Some(&mut replicas.requests)),
            None => (None, None),
        };
        let answer_replicas = async {
            if let Some(places) = places {
                replica_slots::answer(places, ctl).await;
            }
        };
        let ended = pin!(both_ended(&mut self.slots, replicas));
        match select(ended, pin!(join3(tell, answer, answer_replicas))).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((never, (), ()), _)) => never,
        }
    }
}

/// Waits until all slots have ended. If those of one service end, so do the others.
async fn both_ended(
    data: &mut SlotsHandle<DataSlot>,
    replicas: Option<&mut SlotsHandle<ReplicaSlot>>,
) -> Result<(), Error> {
    let Some(replicas) = replicas else { return Ok(data.await?) };
    let (first, second) = match select(data, replicas).await {
        Either::Left((ended, replicas)) => {
            replicas.shutdown_with_grace(GRACE);
            (ended, replicas.await)
        }
        Either::Right((ended, data)) => {
            data.shutdown_with_grace(GRACE);
            (ended, data.await)
        }
    };
    Ok(first.and(second)?)
}
