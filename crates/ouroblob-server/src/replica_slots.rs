use std::net::SocketAddr;
use std::time::Duration;

use futures_channel::mpsc;
use futures_channel::mpsc::UnboundedReceiver;
use futures_util::StreamExt;
use grpc_compio::server::MailboxRef;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use grpc_compio::transport;
use ouroblob_meta::Meta;
use ouroblob_node::Ctl;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::replica::replica_server::ReplicaServer;
use ouroblob_shelf::Shelf;
use ouroblob_types::Disk;

use crate::replica_service::ReplicaService;
use crate::replica_slot::PlaceRequest;
use crate::replica_slot::ReplicaSlot;

/// The thread that serves other nodes, so that moving whole volumes doesn't slow down
/// the users.
#[derive(Debug)]
pub(crate) struct ReplicaSlots {
    pub(crate) handle: SlotsHandle<ReplicaSlot>,
    pub(crate) requests: UnboundedReceiver<PlaceRequest>,
    pub(crate) address: SocketAddr,
}

impl ReplicaSlots {
    pub(crate) async fn start(listen: SocketAddr, keepalive: Duration) -> Result<Self, transport::Error> {
        let (node, requests) = mpsc::unbounded();
        let handle = Slots::new("replica", 1)
            .mailbox(move |_| ReplicaSlot::new(node.clone()))
            .add_server(move |slot| {
                let service =
                    ReplicaServer::new(ReplicaService::new(slot)).max_decoding_message_size(MAX_MESSAGE);
                grpc_compio::server::Server::builder()
                    .listen(listen)
                    .http2_keepalive_interval(keepalive)
                    .add_service(service)
            })
            .serve();
        handle.ready().await?;
        let address = *handle.local_addrs().first().expect("it has a server");
        Ok(Self { handle, requests, address })
    }

    /// Where to tell which shelves there are.
    pub(crate) fn mailbox(&self) -> MailboxRef<Vec<Shelf>> {
        self.handle.mailbox(0)
    }
}

/// Finds places for whole volumes, for as long as somebody asks.
pub(crate) async fn answer<M: Meta>(requests: &mut UnboundedReceiver<PlaceRequest>, ctl: &Ctl<M>) {
    while let Some(PlaceRequest { len, avoid, answer }) = requests.next().await {
        let reserve = |disk| ctl.reserve_elsewhere(disk, len, &avoid);
        // Nobody may need it any more
        let _ = answer.send(reserve(Disk::Ssd).or_else(|_| reserve(Disk::Hdd)));
    }
}
