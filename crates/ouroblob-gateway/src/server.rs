use std::convert::Infallible;
use std::fmt;
use std::future::pending;
use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::thread;
use std::time::Duration;
use std::time::SystemTime;

use compio::io::compat::AsyncStream;
use compio::net::TcpSocket;
use compio::net::TcpStream;
use compio::runtime::Runtime;
use cyper_core::CompioTimer;
use futures_channel::oneshot;
use futures_rustls::TlsAcceptor;
use futures_rustls::rustls;
use futures_rustls::rustls::ServerConfig;
use futures_rustls::rustls::pki_types::CertificateDer;
use futures_rustls::rustls::pki_types::PrivateKeyDer;
use futures_rustls::rustls::pki_types::pem::PemObject;
use futures_util::AsyncBufRead;
use futures_util::AsyncWrite;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::Shared;
use futures_util::future::select;
use futures_util::io::BufReader;
use futures_util::stream::FuturesUnordered;
use hyper::rt::Read;
use hyper::rt::ReadBufCursor;
use hyper::rt::Write;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use ouroblob_trust::validity;
use rustix::net::Shutdown;
use rustix::net::shutdown;

use crate::Store;
use crate::StoreError;
use crate::auth::Keys;
use crate::body_hash;
use crate::gateway::Gateway;
use crate::gateway::Settings;
use crate::steady_store::Background;
use crate::steady_store::SteadyStore;

/// How the server runs.
#[derive(Clone, Debug)]
pub struct ServerOptions {
    /// Where it listens. Port 0 is any that is free.
    pub address: SocketAddr,
    /// Who may use it.
    pub keys: Vec<AccessKey>,
    /// The domain whose subdomains are the buckets, such as `s3.example.com` for
    /// `bucket.s3.example.com`. The path can have the bucket all the same.
    pub domain: Option<String>,
    /// The region that clients are told. If not given, each hears the one that it signs
    /// its requests for. Any is fine there.
    pub region: Option<String>,
    /// How many threads serve requests. If not given, one for each core.
    pub threads: Option<NonZeroUsize>,
    /// How many connections it has at most, of all threads together. More are closed
    /// at once.
    pub max_connections: usize,
    /// What it shows to clients. They connect with TLS then, and not without.
    pub certificate: Option<ServerCertificate>,
}

impl ServerOptions {
    /// Listens at `address` for those who have one of the keys.
    pub fn new(address: SocketAddr, keys: Vec<AccessKey>) -> Self {
        Self {
            address,
            keys,
            domain: None,
            region: None,
            threads: None,
            max_connections: 4096,
            certificate: None,
        }
    }
}

/// What a client signs its requests with.
#[derive(Clone, PartialEq, Eq)]
pub struct AccessKey {
    /// Its public name.
    pub access_key: String,
    /// The secret that only the client and the server know.
    pub secret_key: String,
    /// Whether it can only read and list.
    pub read_only: bool,
    /// The only buckets that it can use, and see. The `*` in a name such as `logs-*` stands for
    /// anything. If not given, it can use all.
    pub buckets: Option<Vec<String>>,
}

impl AccessKey {
    /// Makes one with full rights.
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        let (access_key, secret_key) = (access_key.into(), secret_key.into());
        Self { access_key, secret_key, read_only: false, buckets: None }
    }

    /// Tells whether it can use the bucket.
    pub(crate) fn allows(&self, bucket: &str) -> bool {
        let fits = |pattern: &String| match pattern.split_once('*') {
            Some((start, end)) => bucket.strip_prefix(start).is_some_and(|rest| rest.ends_with(end)),
            None => bucket == pattern,
        };
        self.buckets.as_ref().is_none_or(|patterns| patterns.iter().any(fits))
    }
}

impl fmt::Debug for AccessKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AccessKey")
            .field("access_key", &self.access_key)
            .field("read_only", &self.read_only)
            .field("buckets", &self.buckets)
            .finish_non_exhaustive()
    }
}

/// Who the server is, as in PEM files.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerCertificate {
    /// The certificate, and those that lead from it to one that clients trust.
    pub certificate: Vec<u8>,
    /// Its private key.
    pub key: Vec<u8>,
}

impl fmt::Debug for ServerCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerCertificate").finish_non_exhaustive()
    }
}

impl ServerCertificate {
    /// Returns from when until when it counts.
    fn validity(&self) -> Result<Range<SystemTime>, Error> {
        validity(&self.certificate).map_err(|error| Error::Certificate(error.to_string()))
    }

    fn config(&self) -> Result<Arc<ServerConfig>, Error> {
        let chain: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(&self.certificate).collect();
        let chain = chain.map_err(|error| Error::Certificate(error.to_string()))?;
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|error| Error::Certificate(error.to_string()))?;
        #[allow(deprecated, reason = "the other one needs more to be built")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .and_then(|config| config.with_no_client_auth().with_single_cert(chain, key));
        let mut config = config.map_err(|error| Error::Certificate(error.to_string()))?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Arc::new(config))
    }
}

/// Why the server can't start.
#[must_use]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// It can't listen at the address.
    #[error("can't listen at {address}: {source}")]
    Listen {
        /// The address.
        address: SocketAddr,
        /// Why not.
        source: io::Error,
    },
    /// A thread to serve requests can't be made.
    #[error("can't start a thread to serve requests")]
    Thread(#[source] io::Error),
    /// The store can't be opened: this is what it said.
    #[error("can't open the store: {0}")]
    Store(String),
    /// The certificate or its key can't be read, or they don't belong together.
    #[error("wrong certificate: {0}")]
    Certificate(String),
    /// A thread ended before it could serve requests, as after a panic.
    #[error("a thread to serve requests has ended")]
    ThreadEnded,
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(match std::error::Error::source(&error) {
            Some(source) => format!("{error}: {source}"),
            None => error.to_string(),
        })
    }
}

/// The HTTP server. It runs on threads of its own. If it is dropped, it stops as with
/// [`stop`](Self::stop), but nobody hears when it is done.
#[derive(Debug)]
pub struct Server {
    address: SocketAddr,
    settings: Arc<Settings>,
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
        std::net::TcpListener::bind(options.address)
            .map_err(|source| Error::Listen { address: options.address, source })?;
        body_hash::max_workers();
        let threads = options.threads.or_else(|| thread::available_parallelism().ok());
        let connections = Arc::new(AtomicUsize::new(0));
        let (stop_sender, stop) = oneshot::channel();
        let stop = stop.shared();
        let open = Arc::new(open);
        let validity = options.certificate.as_ref().map(ServerCertificate::validity).transpose()?;
        if validity.as_ref().is_some_and(|validity| !validity.contains(&SystemTime::now())) {
            tracing::error!(
                "the certificate of the gateway has expired, or isn't valid yet: clients won't trust it"
            );
        }
        let settings = Arc::new(Settings {
            keys: RwLock::new(Arc::new(Keys::new(options.keys))),
            domain: options.domain,
            region: options.region,
            tls: options.certificate.map(|certificate| certificate.config()).transpose()?.map(RwLock::new),
            validity: RwLock::new(validity),
        });
        let mut server = Self { address: options.address, settings, _stop: stop_sender, ended: Vec::new() };
        for index in 0..threads.map_or(1, NonZeroUsize::get) {
            let (ready_sender, ready) = oneshot::channel();
            let (ended_sender, ended) = oneshot::channel();
            let (address, open, settings) = (server.address, open.clone(), server.settings.clone());
            let (connections, stop) = (connections.clone(), stop.clone());
            let work = move || {
                run_thread(
                    address,
                    &*open,
                    settings,
                    connections,
                    options.max_connections,
                    stop,
                    ready_sender,
                );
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

    /// Lets those with these keys use it from now on, and nobody else.
    pub fn set_keys(&self, keys: Vec<AccessKey>) {
        *self.settings.keys.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(Keys::new(keys));
    }

    /// Tells whether clients connect with TLS. That never changes.
    pub fn is_encrypted(&self) -> bool {
        self.settings.tls.is_some()
    }

    /// Shows another certificate to all who connect from now on. Without TLS, it does nothing.
    ///
    /// # Errors
    ///
    /// When it can't be read, isn't valid now, or the key isn't that of the certificate. The last
    /// one stays then.
    pub fn set_certificate(&self, certificate: &ServerCertificate) -> Result<(), Error> {
        if let Some(tls) = &self.settings.tls {
            let validity = certificate.validity()?;
            if !validity.contains(&SystemTime::now()) {
                return Err(Error::Certificate("it has expired, or isn't valid yet".to_owned()));
            }
            *tls.write().unwrap_or_else(PoisonError::into_inner) = certificate.config()?;
            *self.settings.validity.write().unwrap_or_else(PoisonError::into_inner) = Some(validity);
        }
        Ok(())
    }

    /// Returns from when until when its certificate counts, if it has one.
    pub fn validity(&self) -> Option<Range<SystemTime>> {
        self.settings.validity.read().unwrap_or_else(PoisonError::into_inner).clone()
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

/// Opens the store, listens, and serves connections until the server stops, and those that
/// are left a bit longer.
fn run_thread<S: Store>(
    address: SocketAddr,
    open: &impl AsyncFn() -> Result<S, StoreError>,
    settings: Arc<Settings>,
    connections: Arc<AtomicUsize>,
    max_connections: usize,
    mut stop: Stop,
    ready: oneshot::Sender<Result<SocketAddr, Error>>,
) {
    let runtime = match Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => return drop(ready.send(Err(Error::Thread(error)))),
    };
    runtime.block_on(async {
        let start = async {
            let store = open().await?;
            let listen = async {
                let socket =
                    if address.is_ipv4() { TcpSocket::new_v4().await? } else { TcpSocket::new_v6().await? };
                socket.set_reuseaddr(true)?;
                // The other threads listen there too
                socket.set_reuseport(true)?;
                socket.bind(address).await?;
                let listener = socket.listen(BACKLOG).await?;
                let address = listener.local_addr()?;
                Ok((listener, address))
            };
            let (listener, address) = listen.await.map_err(|source| Error::Listen { address, source })?;
            Ok((listener, address, store))
        };
        let (listener, address, store) = match start.await {
            Ok(started) => started,
            Err(error) => return drop(ready.send(Err(error))),
        };
        if ready.send(Ok(address)).is_err() {
            return;
        }
        let (background, mut running) = Background::new();
        let store = Rc::new(store);
        let gateway = Rc::new(Gateway { store: SteadyStore::new(store.clone(), background), settings });
        let mut tasks = FuturesUnordered::new();
        let log_panic = |ended: Result<(), _>| {
            if ended.is_err() {
                tracing::error!("a panic ended a connection");
            }
        };

        // Accept connections
        loop {
            let accepted = async {
                // Meanwhile it takes the results of those that end
                let watch = async {
                    while let Some(ended) = tasks.next().await {
                        log_panic(ended);
                    }
                    pending::<Infallible>().await
                };
                match select(pin!(listener.accept()), pin!(watch)).await {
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
            let before = connections.fetch_add(1, Ordering::Relaxed);
            let connection = Connection(connections.clone());
            if before >= max_connections {
                tracing::warn!("too many connections: one is closed");
                continue;
            }
            let served = serve(stream, gateway.clone(), stop.clone()).map(|()| drop(connection));
            tasks.push(compio::runtime::spawn(served));
        }

        // Closing it isn't enough: the kernel keeps it for a moment, for the last accept
        if let Err(error) = shutdown(&listener, Shutdown::Both) {
            tracing::warn!(%error, "can't stop to listen");
        }
        while let Some(ended) = tasks.next().await {
            log_panic(ended);
        }
        // No request can start another change now
        drop(gateway);
        if compio::time::timeout(GRACE_OF_CHANGES, running.next()).await.is_err() {
            tracing::warn!("a change didn't end in time, and is cut off");
        }
        if compio::time::timeout(GRACE_OF_STORE, store.until_settled()).await.is_err() {
            tracing::info!("some work in the background is left to others");
        }
    });
}

/// How many connections the kernel keeps until they are accepted.
const BACKLOG: i32 = 1024;
/// How long a client may take for the headers of a request, and be idle before.
const HEADERS_WITHIN: Duration = Duration::from_secs(60);
/// How long a client may take until its connection is encrypted.
const HANDSHAKE_WITHIN: Duration = Duration::from_secs(10);
/// How long a client may take no data of an answer.
const WRITE_PATIENCE: Duration = Duration::from_secs(60);
/// The most room for the headers of a request.
const MAX_HEADERS: usize = 64 << 10;
/// How old a connection gets, as the certificate of the server may be another one by now.
#[cfg(not(test))]
const MAX_AGE: Duration = Duration::from_secs(60 * 60);
#[cfg(test)]
const MAX_AGE: Duration = Duration::from_secs(2);
/// How long requests may still take once the server stops.
const GRACE: Duration = Duration::from_secs(10);
/// How long the changes may still take after that whose clients have gone.
const GRACE_OF_CHANGES: Duration = Duration::from_secs(5);
/// How long the store may still take after that for what it does in the background.
const GRACE_OF_STORE: Duration = Duration::from_secs(3);
/// How long to wait when no connection can be accepted, as without free files.
const ACCEPT_AGAIN: Duration = Duration::from_millis(100);

/// Is done once the server stops.
pub(crate) type Stop = Shared<oneshot::Receiver<Infallible>>;

/// Counts as one of the connections of all threads until it is dropped.
struct Connection(Arc<AtomicUsize>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Answers the requests that come over a connection.
async fn serve<S: Store>(stream: TcpStream, gateway: Rc<Gateway<S>>, mut stop: Stop) {
    let _ = stream.set_nodelay(true);
    let stream = AsyncStream::with_capacity(BUFFER, stream);
    let stream: Pin<Box<dyn Duplex>> = match &gateway.settings.tls {
        None => Box::pin(stream),
        Some(tls) => {
            let config = tls.read().unwrap_or_else(PoisonError::into_inner).clone();
            let acceptor = TlsAcceptor::from(config);
            let accepted = compio::time::timeout(HANDSHAKE_WITHIN, acceptor.accept(Box::pin(stream)));
            match select(pin!(accepted), &mut stop).await {
                Either::Left((Ok(Ok(stream)), _)) => Box::pin(BufReader::with_capacity(BUFFER, stream)),
                Either::Left((Ok(Err(error)), _)) => {
                    return tracing::debug!(%error, "a client doesn't talk TLS as it should");
                }
                Either::Left((Err(_), _)) => return tracing::debug!("a client takes too long to start TLS"),
                Either::Right(_) => return,
            }
        }
    };
    let stream = Stream { stream, waiting: None };
    let service = service_fn(async |request| Ok::<_, Infallible>(gateway.answer(request).await));
    let connection = http1::Builder::new()
        .timer(CompioTimer)
        .header_read_timeout(HEADERS_WITHIN)
        .max_buf_size(MAX_HEADERS)
        .serve_connection(stream, service);
    let mut connection = pin!(connection);
    let result = 'served: {
        let age = pin!(compio::time::sleep(MAX_AGE));
        match select(connection.as_mut(), select(&mut stop, age)).await {
            Either::Left((result, _)) => break 'served result,
            Either::Right((Either::Left(_), _)) => {}
            Either::Right((Either::Right(_), _)) => {
                // A request that runs may take as long as it needs
                connection.as_mut().graceful_shutdown();
                if let Either::Left((result, _)) = select(connection.as_mut(), &mut stop).await {
                    break 'served result;
                }
            }
        }
        connection.as_mut().graceful_shutdown();
        match compio::time::timeout(GRACE, connection).await {
            Ok(result) => result,
            Err(_) => return tracing::warn!("a request didn't end in time, and is cut off"),
        }
    };
    if let Err(error) = result {
        tracing::debug!(%error, "a connection failed");
    }
}

/// How much is read or written at once.
const BUFFER: usize = 64 << 10;

/// A connection to a client, encrypted or not.
trait Duplex: AsyncBufRead + AsyncWrite {}

impl<T: AsyncBufRead + AsyncWrite> Duplex for T {}

/// A connection as hyper wants it. It fails when the client takes no data for too long.
pub(crate) struct Stream {
    stream: Pin<Box<dyn Duplex>>,
    /// Runs while a write has to wait.
    waiting: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl Stream {
    /// Passes on what a write says, unless it has waited for too long.
    fn unless_stuck<T>(&mut self, cx: &mut Context<'_>, written: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if written.is_ready() {
            self.waiting = None;
            return written;
        }
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(compio::time::sleep(WRITE_PATIENCE)));
        ready!(waiting.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl Read for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buffer: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let data = ready!(self.stream.as_mut().poll_fill_buf(cx))?;
        let length = data.len().min(buffer.remaining());
        buffer.put_slice(&data[..length]);
        self.stream.as_mut().consume(length);
        Poll::Ready(Ok(()))
    }
}

impl Write for Stream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let written = self.stream.as_mut().poll_write(cx, data);
        self.unless_stuck(cx, written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let written = self.stream.as_mut().poll_flush(cx);
        self.unless_stuck(cx, written)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let written = self.stream.as_mut().poll_close(cx);
        self.unless_stuck(cx, written)
    }
}

#[cfg(test)]
#[path = "tests/server.rs"]
mod tests;
