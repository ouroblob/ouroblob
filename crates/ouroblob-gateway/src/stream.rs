use std::io;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use futures_util::AsyncBufRead;
use futures_util::AsyncWrite;
use hyper::rt::Read;
use hyper::rt::ReadBufCursor;
use hyper::rt::Write;

/// How much is read or written at once.
const BUFFER: usize = 64 << 10;

/// A connection as hyper wants it. It fails when the client takes no data for too long.
pub(crate) struct Stream {
    stream: Pin<Box<AsyncStream<TcpStream>>>,
    patience: Duration,
    /// Runs while a write has to wait.
    waiting: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl Stream {
    pub(crate) fn new(stream: TcpStream, patience: Duration) -> Self {
        Self { stream: Box::pin(AsyncStream::with_capacity(BUFFER, stream)), patience, waiting: None }
    }

    /// Passes on what a write says, unless it has waited for too long.
    fn unless_stuck<T>(&mut self, cx: &mut Context<'_>, written: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if written.is_ready() {
            self.waiting = None;
            return written;
        }
        let patience = self.patience;
        let waiting = self.waiting.get_or_insert_with(|| Box::pin(compio::time::sleep(patience)));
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
