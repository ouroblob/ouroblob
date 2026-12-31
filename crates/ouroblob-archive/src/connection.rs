use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use futures_channel::oneshot;
use futures_rustls::TlsConnector;
use futures_rustls::rustls::ClientConfig;
use futures_rustls::rustls::pki_types::ServerName;
use futures_util::AsyncBufRead;
use futures_util::AsyncWrite;
use futures_util::io::BufReader;
use hyper::body::Body;
use hyper::body::Frame;
use hyper::body::SizeHint;
use hyper::client::conn::http1;
use hyper::client::conn::http1::SendRequest;
use hyper::rt::Read;
use hyper::rt::ReadBufCursor;
use hyper::rt::Write;

/// How much is read or written at once.
const BUFFER: usize = 64 << 10;
/// How long a connection may be idle. Most servers wait longer until they close it.
const MAX_IDLE: Duration = Duration::from_secs(10);
/// How much of a body counts as progress.
const PIECE: usize = 256 << 10;

/// The connections to one server, up to a limit.
pub(crate) struct Connections {
    host: String,
    port: u16,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    idle: RefCell<Vec<(Instant, Connection)>>,
    /// How many more can be used now, and who waits for one.
    free: Cell<usize>,
    waiting: RefCell<VecDeque<oneshot::Sender<Permit>>>,
}

/// The right to use one connection.
pub(crate) struct Permit(Option<Rc<Connections>>);

/// A connection that is open. Nothing is left of it when it is dropped, so an answer that
/// comes too late is never taken for that of the next request.
pub(crate) struct Connection {
    pub(crate) sender: SendRequest<RequestBody>,
    _task: JoinHandle<()>,
}

impl Connections {
    pub(crate) fn new(
        host: String,
        port: u16,
        tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
        limit: usize,
    ) -> Self {
        let tls = tls.map(|(config, name)| (TlsConnector::from(config), name));
        let (idle, waiting) = (RefCell::default(), RefCell::default());
        Self { host, port, tls, idle, free: Cell::new(limit), waiting }
    }

    /// Waits until fewer connections than the limit are used. Returns nothing if all who wait
    /// are [refused](Self::refuse_waiting).
    pub(crate) async fn permit(self: &Rc<Self>) -> Option<Permit> {
        if let Some(free) = self.free.get().checked_sub(1) {
            self.free.set(free);
            return Some(Permit(Some(self.clone())));
        }
        let (sender, receiver) = oneshot::channel();
        self.waiting.borrow_mut().push_back(sender);
        receiver.await.ok()
    }

    /// Lets nobody wait any more.
    pub(crate) fn refuse_waiting(&self) {
        self.waiting.take();
    }

    /// Returns a connection that was used before, or a new one.
    pub(crate) async fn connect(&self) -> io::Result<Connection> {
        loop {
            // Not while it waits below
            let Some((since, mut connection)) = self.idle.borrow_mut().pop() else { break };
            if since.elapsed() < MAX_IDLE && connection.sender.ready().await.is_ok() {
                return Ok(connection);
            }
        }
        let stream = TcpStream::connect((self.host.as_str(), self.port)).await?;
        stream.set_nodelay(true)?;
        let stream = AsyncStream::with_capacity(BUFFER, stream);
        let stream: Pin<Box<dyn Duplex>> = match &self.tls {
            None => Box::pin(stream),
            Some((tls, name)) => {
                let stream = tls.connect(name.clone(), Box::pin(stream)).await?;
                Box::pin(BufReader::with_capacity(BUFFER, stream))
            }
        };
        let (sender, connection) = http1::handshake(Stream(stream)).await.map_err(io::Error::other)?;
        // Whoever sends a request hears why it fails
        let task = spawn(async move { drop(connection.await) });
        Ok(Connection { sender, _task: task })
    }

    /// Keeps a connection whose last answer was read to its end.
    pub(crate) fn keep(&self, connection: Connection) {
        let mut idle = self.idle.borrow_mut();
        idle.retain(|(since, _)| since.elapsed() < MAX_IDLE);
        idle.push((Instant::now(), connection));
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(connections) = self.0.take() else { return };
        loop {
            let Some(waiting) = connections.waiting.borrow_mut().pop_front() else { break };
            match waiting.send(Permit(Some(connections.clone()))) {
                Ok(()) => return,
                // It doesn't wait any more
                Err(mut permit) => permit.0 = None,
            }
        }
        connections.free.set(connections.free.get() + 1);
    }
}

/// The body of a request, in pieces. It notes when one is taken.
pub(crate) struct RequestBody {
    pieces: VecDeque<Bytes>,
    left: u64,
    progress: Rc<Cell<Instant>>,
}

impl RequestBody {
    pub(crate) fn new(pieces: &[Bytes], progress: Rc<Cell<Instant>>) -> Self {
        let left = pieces.iter().map(|piece| piece.len() as u64).sum();
        Self { pieces: pieces.iter().cloned().collect(), left, progress }
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let Some(mut piece) = self.pieces.pop_front() else { return Poll::Ready(None) };
        if piece.len() > PIECE {
            self.pieces.push_front(piece.split_off(PIECE));
        }
        self.left -= piece.len() as u64;
        self.progress.set(Instant::now());
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.pieces.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

/// A connection, encrypted or not.
trait Duplex: AsyncBufRead + AsyncWrite {}

impl<T: AsyncBufRead + AsyncWrite> Duplex for T {}

/// A connection as hyper wants it.
struct Stream(Pin<Box<dyn Duplex>>);

impl Read for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buffer: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let data = ready!(self.0.as_mut().poll_fill_buf(cx))?;
        let length = data.len().min(buffer.remaining());
        buffer.put_slice(&data[..length]);
        self.0.as_mut().consume(length);
        Poll::Ready(Ok(()))
    }
}

impl Write for Stream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        self.0.as_mut().poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.as_mut().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.as_mut().poll_close(cx)
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/connection.rs"]
mod tests;
