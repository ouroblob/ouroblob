use std::convert::Infallible;
use std::future::pending;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use compio::net::TcpListener;
use compio::net::TcpSocket;
use compio::net::TcpStream;
use compio::runtime::JoinHandle;
use cyper_core::CompioTimer;
use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::Shared;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use rustix::net::Shutdown;
use rustix::net::shutdown;

use crate::Store;
use crate::background::Running;
use crate::gateway::Gateway;
use crate::stream::Stream;

/// How many connections the kernel keeps until they are accepted.
const BACKLOG: i32 = 1024;
/// How long a client may take for the headers of a request, and be idle before.
const HEADERS_WITHIN: Duration = Duration::from_secs(60);
/// How long a client may take no data of an answer.
const WRITE_PATIENCE: Duration = Duration::from_secs(60);
/// The most room for the headers of a request.
const MAX_HEADERS: usize = 64 << 10;
/// How long requests may still take once the server stops.
const GRACE: Duration = Duration::from_secs(10);
/// How long the changes may still take after that whose clients have gone.
const GRACE_OF_CHANGES: Duration = Duration::from_secs(5);
/// How long to wait when no connection can be accepted, as without free files.
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);

/// Is done once the server stops.
pub(crate) type Stop = Shared<oneshot::Receiver<Infallible>>;

/// Counts the connections of all threads.
#[derive(Clone, Debug)]
pub(crate) struct Connections {
    open: Arc<AtomicUsize>,
    max: usize,
}

impl Connections {
    pub(crate) fn new(max: usize) -> Self {
        Self { open: Arc::default(), max }
    }

    /// Counts one more until the result is dropped, unless there are too many.
    fn add(&self) -> Option<Connection> {
        let connection = Connection(self.open.clone());
        (self.open.fetch_add(1, Ordering::Relaxed) < self.max).then_some(connection)
    }
}

struct Connection(Arc<AtomicUsize>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Listens at an address where other threads of the process may listen too.
pub(crate) async fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() { TcpSocket::new_v4().await? } else { TcpSocket::new_v6().await? };
    socket.set_reuseaddr(true)?;
    socket.set_reuseport(true)?;
    socket.bind(address).await?;
    socket.listen(BACKLOG).await
}

/// Serves connections until the server stops, and those that are left a bit longer.
pub(crate) async fn run<S: Store>(
    listener: TcpListener,
    gateway: Gateway<S>,
    connections: Connections,
    mut stop: Stop,
    mut running: Running,
) {
    let gateway = Rc::new(gateway);
    let mut tasks = FuturesUnordered::new();
    loop {
        let accepted = async {
            match select(pin!(listener.accept()), pin!(watch(&mut tasks))).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right((never, _)) => match never {},
            }
        };
        let stream = match select(&mut stop, pin!(accepted)).await {
            Either::Left(_) => break,
            Either::Right((Ok((stream, _)), _)) => stream,
            Either::Right((Err(error), _)) => {
                tracing::warn!(%error, "can't accept a connection");
                compio::time::sleep(ACCEPT_AGAIN).await;
                continue;
            }
        };
        match connections.add() {
            Some(connection) => {
                let served = serve(stream, gateway.clone(), stop.clone()).map(|()| drop(connection));
                tasks.push(compio::runtime::spawn(served));
            }
            None => tracing::warn!("too many connections: one is closed"),
        }
    }
    // Closing it isn't enough: the kernel keeps it for a moment, for the last accept
    if let Err(error) = shutdown(&listener, Shutdown::Both) {
        tracing::warn!(%error, "can't stop to listen");
    }
    while let Some(ended) = tasks.next().await {
        log_panic(&ended);
    }
    // No request can start another change now
    drop(gateway);
    if compio::time::timeout(GRACE_OF_CHANGES, running.next()).await.is_err() {
        tracing::warn!("a change didn't end in time, and is cut off");
    }
}

/// Takes the results of the tasks that end, and goes on forever.
async fn watch(tasks: &mut FuturesUnordered<JoinHandle<()>>) -> Infallible {
    while let Some(ended) = tasks.next().await {
        log_panic(&ended);
    }
    pending().await
}

fn log_panic<E>(ended: &Result<(), E>) {
    if ended.is_err() {
        tracing::error!("a panic ended a connection");
    }
}

async fn serve<S: Store>(stream: TcpStream, gateway: Rc<Gateway<S>>, stop: Stop) {
    let _ = stream.set_nodelay(true);
    let service = service_fn(async |request| Ok::<_, Infallible>(gateway.answer(request).await));
    let connection = http1::Builder::new()
        .timer(CompioTimer)
        .header_read_timeout(HEADERS_WITHIN)
        .max_buf_size(MAX_HEADERS)
        .serve_connection(Stream::new(stream, WRITE_PATIENCE), service);
    let mut connection = pin!(connection);
    let result = match select(connection.as_mut(), stop).await {
        Either::Left((result, _)) => result,
        Either::Right(_) => {
            connection.as_mut().graceful_shutdown();
            match compio::time::timeout(GRACE, connection).await {
                Ok(result) => result,
                Err(_) => return tracing::warn!("a request didn't end in time, and is cut off"),
            }
        }
    };
    if let Err(error) = result {
        tracing::debug!(%error, "a connection failed");
    }
}
