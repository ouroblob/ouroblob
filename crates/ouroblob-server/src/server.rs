use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_meta::Meta;
use ouroblob_node::Ctl;
use ouroblob_proto::MAX_MESSAGE;
use ouroblob_proto::ouroblob_server::OuroblobServer;

use crate::Error;
use crate::ServerOptions;
use crate::service::Service;
use crate::slot::DataSlot;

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
    count: u32,
    address: SocketAddr,
}

impl Server {
    /// Starts the slots, and returns once all of them listen. They have no shelves
    /// until [`run`](Self::run) gives them some.
    ///
    /// # Errors
    ///
    /// When the address can't be used, or a thread can't be started.
    pub async fn start(options: ServerOptions) -> Result<Self, Error> {
        let slots = Slots::new("data", options.slots.get())
            .mailbox(|_| DataSlot::default())
            .add_server(move |slot| {
                let service = OuroblobServer::new(Service::new(slot)).max_decoding_message_size(MAX_MESSAGE);
                grpc_compio::server::Server::builder()
                    .listen(options.listen)
                    .http2_keepalive_interval(KEEPALIVE)
                    .add_service(service)
            })
            .serve();
        slots.ready().await?;
        let address = *slots.local_addrs().first().expect("it has a server");
        let count = u32::try_from(options.slots.get()).expect("there can't be so many threads");
        Ok(Self { slots, count, address })
    }

    /// Returns where it listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Gives the slots what they need of the node, for as long as they run. Returns why
    /// they have stopped.
    pub async fn run<M: Meta>(&mut self, ctl: &Ctl<M>) -> Error {
        let (slots, count) = (&mut self.slots, self.count);
        let boxes: Vec<_> = (0..count).map(|slot| slots.mailbox(slot)).collect();
        let tell = pin!(async {
            loop {
                let shelves = ctl.shelves();
                // One that has stopped needs none
                join_all(boxes.iter().map(|slot| slot.mail(shelves.clone()))).await;
                ctl.shelves_changed().await;
            }
        });
        match select(slots, tell).await {
            Either::Left((Err(error), _)) => error.into(),
            Either::Left((Ok(()), _)) => Error::Ended,
            Either::Right((never, _)) => never,
        }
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
