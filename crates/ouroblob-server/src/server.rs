use std::net::SocketAddr;
use std::time::Duration;

use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_server::OuroblobServer;

use crate::Error;
use crate::ServerOptions;
use crate::service::Service;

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
    slots: SlotsHandle,
    address: SocketAddr,
}

impl Server {
    /// Starts the slots, and returns once all of them listen.
    ///
    /// # Errors
    ///
    /// When the address can't be used, or a thread can't be started.
    pub async fn start(options: ServerOptions) -> Result<Self, Error> {
        let slots = Slots::new("data", options.slots.get()).add_server(move |_| {
            let service = OuroblobServer::new(Service).max_decoding_message_size(MAX_MESSAGE);
            grpc_compio::server::Server::builder()
                .listen(options.listen)
                .http2_keepalive_interval(KEEPALIVE)
                .add_service(service)
        });
        let slots = slots.serve();
        slots.ready().await?;
        let address = *slots.local_addrs().first().expect("it has a server");
        Ok(Self { slots, address })
    }

    /// Returns where it listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Accepts nothing new, and returns once the slots have ended. The calls have up to
    /// 10 seconds for that.
    ///
    /// # Errors
    ///
    /// When a slot has failed.
    pub async fn stop(self) -> Result<(), Error> {
        self.slots.shutdown_with_grace(GRACE);
        Ok(self.slots.await?)
    }
}
