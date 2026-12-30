use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::server::MailboxRef;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use grpc_compio::transport;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::replica::replica_server::ReplicaServer;
use ouroblob_shelf::Shelf;

use crate::replica_service::ReplicaService;
use crate::replica_slot::ReplicaSlot;

/// The thread that serves other nodes, so that moving whole volumes doesn't slow down
/// the users.
#[derive(Debug)]
pub(crate) struct ReplicaSlots {
    pub(crate) handle: SlotsHandle<ReplicaSlot>,
}

impl ReplicaSlots {
    pub(crate) async fn start(listen: SocketAddr, keepalive: Duration) -> Result<Self, transport::Error> {
        let handle = Slots::new("replica", 1)
            .mailbox(|_| ReplicaSlot::default())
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
        Ok(Self { handle })
    }

    /// Where to tell which shelves there are.
    pub(crate) fn mailbox(&self) -> MailboxRef<Vec<Shelf>> {
        self.handle.mailbox(0)
    }
}
