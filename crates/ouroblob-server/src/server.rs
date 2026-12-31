use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::Ordering;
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
use ouroblob_metrics::Page;
use ouroblob_node::Ctl;
use ouroblob_proto::MAX_FRAME;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_server::OuroblobServer;
use ouroblob_proto::replica::replica_server::ReplicaServer;
use ouroblob_trust::Trust;
use ouroblob_types::Disk;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::NodeId;

use crate::exchange;
use crate::replica;
use crate::replica::PlaceRequest;
use crate::replica::ReplicaService;
use crate::replica::ReplicaSlot;
use crate::slot;
use crate::slot::DataSlot;
use crate::slot::NodeShelves;
use crate::slot::Service;
use crate::slot::VolumeRequest;

/// How long the calls have to end when the node stops, and then the volumes to be
/// closed.
const GRACE: Duration = Duration::from_secs(10);
/// How long a connection stays, as the certificate or the CA of the other side may not count any
/// more. Calls that run may end first.
const MAX_AGE: Duration = Duration::from_secs(60 * 60);
/// How long they have for that.
const MAX_AGE_GRACE: Duration = Duration::from_secs(10 * 60);
/// How long those of the compactor have that write a whole volume, or list what is in one. They would
/// begin from the start if they were cut off, each time if there is much to do or a disk is slow.
/// What takes longer than this counts for nobody any more.
const VOLUME_GRACE: Duration = MAX_WRITE_TIME;
/// How long a client may be silent before it is asked whether it is still there.
const KEEPALIVE: Duration = Duration::from_secs(60);

/// How a node serves its clients.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerOptions {
    /// Where it listens. Port 0 is one that is free.
    pub listen: SocketAddr,
    /// The number of data slots, each of which has a thread to itself.
    pub slots: NonZeroUsize,
    /// Where it listens for other nodes, if it does.
    pub internal_listen: Option<SocketAddr>,
    /// Whether every chunk is on disk before it is confirmed. If not, the system has it
    /// then, and it is synced within about 5 seconds: only a power cut can lose it. Those
    /// that ask for it are on disk in any case.
    pub sync: bool,
    /// How many bytes of chunks may wait in memory until they are written, with a part only for
    /// small ones. The clients keep the others until there is room. Each slot always takes
    /// one, and all that nobody announces: those of the compactor, and those of up to 64 KiB,
    /// of which each thread of a gateway has at most 8 MiB on their way. The small requests of
    /// `Exchange` have a quarter as much for themselves.
    pub max_waiting: u64,
}

/// Why a node can't serve its clients.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The slots can't start, or one of them has failed.
    #[error("can't serve the clients: {0}")]
    Slots(#[from] grpc_compio::transport::Error),
    /// The slots have ended without an error, but nobody has stopped them.
    #[error("the data slots have ended")]
    Ended,
    /// Whoever reaches the internal service can delete data, and nothing says who may.
    #[error("other nodes can't be served without a secret of the cluster")]
    NoSecret,
}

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
    replicas: Option<Replicas>,
}

/// The thread that serves other nodes, so that moving whole volumes doesn't slow down
/// the users.
#[derive(Debug)]
struct Replicas {
    slots: SlotsHandle<ReplicaSlot>,
    requests: UnboundedReceiver<PlaceRequest>,
    address: SocketAddr,
}

impl Server {
    /// Starts the slots of a node, and returns once all of them listen. They have no shelves
    /// until [`run`](Self::run) gives them some. What it does for other nodes, it
    /// does only for those that know a secret. With certificates, all who connect need one, too.
    ///
    /// # Errors
    ///
    /// When the address can't be used, a thread can't be started, the certificates are wrong, or
    /// others are to be served and there is no secret to know them by.
    pub async fn start(options: ServerOptions, node: NodeId, trust: Trust) -> Result<Self, Error> {
        if options.internal_listen.is_some() && !trust.secrets().can_guard() {
            return Err(Error::NoSecret);
        }
        _ = trust.secure(grpc_compio::server::Server::builder())?;
        let encrypted = trust.clone();
        let builder = move |grace| {
            let builder = grpc_compio::server::Server::builder()
                .http2_keepalive_interval(KEEPALIVE)
                .max_connection_age(MAX_AGE)
                .max_connection_age_grace(grace);
            encrypted.secure(builder).expect("it was tried above")
        };
        let internal_builder = builder.clone();
        let (sender, requests) = mpsc::unbounded();
        let max_waiting = options.max_waiting / options.slots.get() as u64;
        let slots = Slots::new("data", options.slots.get())
            .mailbox(move |slot| DataSlot::new(&slot, sender.clone(), options.sync, max_waiting))
            .add_server(move |slot| {
                let service = OuroblobServer::new(Service { slot }).max_decoding_message_size(MAX_MESSAGE);
                builder(MAX_AGE_GRACE).listen(options.listen).max_frame_size(MAX_FRAME).add_service(service)
            })
            .serve();
        slots.ready().await?;
        let replicas = match options.internal_listen {
            Some(listen) => {
                let (sender, requests) = mpsc::unbounded();
                let slots = Slots::new("replica", 1)
                    .mailbox(move |_| ReplicaSlot::new(sender.clone()))
                    .add_server(move |slot| {
                        let guard = trust.guard(node);
                        let service = ReplicaServer::new(ReplicaService { slot });
                        internal_builder(VOLUME_GRACE)
                            .listen(listen)
                            .interceptor(guard.clone())
                            .add_service(guard)
                            .add_service(service.max_decoding_message_size(MAX_MESSAGE))
                    })
                    .serve();
                slots.ready().await?;
                let address = *slots.local_addrs().first().expect("it has a server");
                Some(Replicas { slots, requests, address })
            }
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
            replicas.slots.shutdown_with_grace(GRACE);
        }
        self.until_ended(ctl).await
    }

    /// Tells the slots which shelves there are and gives them volumes, until they have
    /// ended.
    async fn until_ended<M: Meta>(&mut self, ctl: &Ctl<M>) -> Result<(), Error> {
        let data = (0..self.count).map(|slot| self.slots.mailbox(slot));
        let replica = self.replicas.as_ref().map(|replicas| replicas.slots.mailbox(0));
        let boxes: Vec<_> = data.chain(replica).collect();
        let tell = async {
            loop {
                let closed = ctl.shelves_closed().into_iter().collect();
                let shelves = NodeShelves { all: ctl.shelves(), closed };
                // One that has stopped needs none
                join_all(boxes.iter().map(|slot| slot.mail(shelves.clone()))).await;
                ctl.shelves_changed().await;
            }
        };
        let answer = self.requests.by_ref().for_each(async |request: VolumeRequest| {
            let VolumeRequest { frees_space, answer } = request;
            let users = ctl.reserve(Disk::Ssd).or_else(|_| ctl.reserve(Disk::Hdd));
            let reservation = match users {
                Ok(reservation) => Ok((reservation, false)),
                Err(_) if frees_space => {
                    let reserve = |disk| ctl.reserve_elsewhere(disk, 0, &[], true);
                    let reserved = reserve(Disk::Ssd).or_else(|_| reserve(Disk::Hdd));
                    reserved.map(|reservation| (reservation, true))
                }
                Err(error) => Err(error),
            };
            // Nobody may need it any more
            let _ = answer.send(reservation);
        });
        let (replicas, places) = match &mut self.replicas {
            Some(replicas) => (Some(&mut replicas.slots), Some(&mut replicas.requests)),
            None => (None, None),
        };
        let answer_replicas = async {
            let Some(places) = places else { return };
            while let Some(PlaceRequest { len, avoid, frees_space, answer }) = places.next().await {
                let reserve = |disk| ctl.reserve_elsewhere(disk, len, &avoid, frees_space);
                // Nobody may need it any more
                let _ = answer.send(reserve(Disk::Ssd).or_else(|_| reserve(Disk::Hdd)));
            }
        };
        let data = &mut self.slots;
        let ended = pin!(async {
            let Some(replicas) = replicas else { return Ok(data.await?) };
            // If those of one service end, so do the others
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
        });
        match select(ended, pin!(join3(tell, answer, answer_replicas))).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((never, (), ()), _)) => never,
        }
    }
}

/// Writes what the slots of this process have done.
pub fn metrics(page: &mut Page) {
    page.calls(
        "ouroblob_node_calls",
        "The calls to this node: chunks of clients, and what others do with whole volumes.",
        &[
            ("chunk_write", &slot::WRITES),
            ("chunk_read", &slot::READS),
            ("volume_write", &replica::WRITES),
            ("volume_read", &replica::READS),
            ("volume_delete", &replica::DELETES),
        ],
    );
    let bytes = [
        ("kind=\"chunk_write\"", slot::WRITTEN_BYTES.get()),
        ("kind=\"chunk_read\"", slot::READ_BYTES.get()),
        ("kind=\"volume_write\"", replica::WRITTEN_BYTES.get()),
        ("kind=\"volume_read\"", replica::READ_BYTES.get()),
    ];
    page.counter("ouroblob_node_bytes_total", "The data of these calls.", bytes);
    let lanes = ["kind=\"write\"", "kind=\"read\""];
    let help = "The small requests that were refused as their slot had no memory left for them.";
    let refused = lanes.into_iter().zip(&exchange::REFUSED).map(|(kind, count)| (kind, count.get()));
    page.counter("ouroblob_exchange_refused_total", help, refused);
    let help = "The most memory that small requests of one slot have had since the start.";
    let most = lanes.into_iter().zip(&exchange::MOST);
    let most = most.map(|(kind, most)| (kind.to_owned(), most.load(Ordering::Relaxed) as f64));
    page.gauge("ouroblob_exchange_most_bytes", help, most);
    let help = "How long the syncs take that no write waits for.";
    page.histogram("ouroblob_sync_seconds", help, [(String::new(), &slot::SYNCS)]);
    let help = "How many of them have failed. Then chunks may be lost that were confirmed.";
    page.counter("ouroblob_sync_failed_total", help, [("", slot::SYNCS_FAILED.get())]);
    let help = "All that was confirmed before that time is on disk, or its volume is being closed.";
    page.gauge("ouroblob_sync_lag_seconds", help, [(String::new(), slot::sync_lag().as_secs_f64())]);
}
