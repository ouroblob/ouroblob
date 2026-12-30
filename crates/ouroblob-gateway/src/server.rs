use std::convert::Infallible;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::FutureExt;

use crate::Error;
use crate::ServerOptions;
use crate::Store;
use crate::StoreError;
use crate::background::Background;
use crate::gateway::Gateway;
use crate::gateway::Settings;
use crate::steady_store::SteadyStore;
use crate::worker;
use crate::worker::Connections;
use crate::worker::Stop;

/// The HTTP server. It runs on threads of its own. If it is dropped, it stops as with
/// [`stop`](Self::stop), but nobody hears when it is done.
#[derive(Debug)]
pub struct Server {
    address: SocketAddr,
    _stop: oneshot::Sender<Infallible>,
    ended: Vec<oneshot::Receiver<Infallible>>,
}

impl Server {
    /// Starts it, and returns once all of its threads accept connections. Each of
    /// them opens the store for itself.
    ///
    /// # Errors
    ///
    /// When it can't listen at the address, or the store can't be opened.
    pub async fn start<S: Store>(
        options: ServerOptions,
        open: impl AsyncFn() -> Result<S, StoreError> + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        // Otherwise the port would be shared with another server that runs already
        TcpListener::bind(options.address)
            .map_err(|source| Error::Listen { address: options.address, source })?;
        let threads = options.threads.or_else(|| thread::available_parallelism().ok());
        let connections = Connections::new(options.max_connections);
        let (stop_sender, stop) = oneshot::channel();
        let stop = stop.shared();
        let open = Arc::new(open);
        let settings = Arc::new(Settings::new(&options));
        let mut server = Self { address: options.address, _stop: stop_sender, ended: Vec::new() };
        for index in 0..threads.map_or(1, NonZeroUsize::get) {
            let (ready_sender, ready) = oneshot::channel();
            let (ended_sender, ended) = oneshot::channel();
            let (address, open, settings) = (server.address, open.clone(), settings.clone());
            let (connections, stop) = (connections.clone(), stop.clone());
            let work = move || {
                run_thread(address, &*open, settings, connections, stop, ready_sender);
                drop(ended_sender);
            };
            thread::Builder::new().name(format!("gateway-{index}")).spawn(work).map_err(Error::Thread)?;
            // Port 0 is chosen by the first thread, for all
            server.address = ready.await.map_err(|_| Error::ThreadEnded)??;
            server.ended.push(ended);
        }
        Ok(server)
    }

    /// Returns where it listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Stops it: requests that run may end, but not if they take too long.
    pub async fn stop(self) {
        let Self { _stop: stop, ended, .. } = self;
        drop(stop);
        for ended in ended {
            // It never sends, but goes away
            let _ = ended.await;
        }
    }
}

fn run_thread<S: Store>(
    address: SocketAddr,
    open: &impl AsyncFn() -> Result<S, StoreError>,
    settings: Arc<Settings>,
    connections: Connections,
    stop: Stop,
    ready: oneshot::Sender<Result<SocketAddr, Error>>,
) {
    let runtime = match Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => return drop(ready.send(Err(Error::Thread(error)))),
    };
    runtime.block_on(async {
        let start = async {
            let store = open().await?;
            let listen = |source| Error::Listen { address, source };
            let listener = worker::listen(address).await.map_err(listen)?;
            let address = listener.local_addr().map_err(listen)?;
            Ok((listener, address, store))
        };
        match start.await {
            Ok((listener, address, store)) => {
                if ready.send(Ok(address)).is_ok() {
                    let (background, running) = Background::new();
                    let gateway = Gateway::new(SteadyStore::new(store, background), settings);
                    worker::run(listener, gateway, connections, stop, running).await;
                }
            }
            Err(error) => drop(ready.send(Err(error))),
        }
    });
}

#[cfg(test)]
#[path = "tests/server.rs"]
mod tests;
