use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::pending;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use compio::BufResult;
use compio::io::AsyncReadExt;
use compio::io::AsyncWrite;
use compio::io::AsyncWriteExt;
use compio::net::TcpListener;
use compio::net::TcpStream;
use compio::time::timeout;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;

use crate::Page;

/// How many connections there are at the same time. The oldest one is closed for one more: whoever
/// asks for something has its answer long before.
const CONNECTIONS: usize = 64;
/// How long a request and its answer may take.
const PATIENCE: Duration = Duration::from_secs(5);
/// The most bytes that a request has.
const MAX_REQUEST: usize = 8 << 10;
/// How long to wait after a connection couldn't be accepted.
const RETRY_AFTER: Duration = Duration::from_secs(1);

/// Answers whoever asks how the program is: `/metrics` for Prometheus, `/-/healthy` as long as
/// it runs, and `/-/ready` once it can do its work.
#[derive(Debug)]
pub struct Listener(TcpListener);

impl Listener {
    /// Listens at that address. Port 0 is one that is free.
    ///
    /// # Errors
    ///
    /// When the address can't be used.
    pub async fn bind(address: SocketAddr) -> io::Result<Self> {
        Ok(Self(TcpListener::bind(address).await?))
    }

    /// Returns where it listens.
    ///
    /// # Errors
    ///
    /// When the system doesn't tell.
    pub fn address(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    /// Answers all requests, and never ends. `ready` says why the program can't do its work now,
    /// if it can't.
    pub async fn serve(&self, page: impl Fn() -> Page, ready: impl Fn() -> Result<(), String>) {
        let answer = async |mut stream: TcpStream| {
            let work = async {
                let mut request = Vec::with_capacity(MAX_REQUEST);
                while !request.windows(4).any(|end| end == b"\r\n\r\n") {
                    let BufResult(read, buf) = stream.append(request).await;
                    request = buf;
                    // It is too long, or cut off
                    if read? == 0 || request.len() >= MAX_REQUEST {
                        return Ok(());
                    }
                }
                let line = request.split(|byte| *byte == b'\r').next().unwrap_or_default();
                let mut words = line.split(|byte| *byte == b' ');
                let (method, path) = (words.next().unwrap_or_default(), words.next().unwrap_or_default());
                let path = path.split(|byte| *byte == b'?').next().unwrap_or_default();
                let (status, body) = match path {
                    _ if method != b"GET" => ("405 Method Not Allowed", "only GET is allowed\n".to_owned()),
                    b"/metrics" => ("200 OK", page().into_text()),
                    b"/-/healthy" => ("200 OK", "ok\n".to_owned()),
                    b"/-/ready" => match ready() {
                        Ok(()) => ("200 OK", "ok\n".to_owned()),
                        Err(reason) => ("503 Service Unavailable", reason + "\n"),
                    },
                    _ => ("404 Not Found", "there are /metrics, /-/healthy and /-/ready\n".to_owned()),
                };
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                stream.write_all(head + &body).await.0?;
                stream.shutdown().await
            };
            match timeout(PATIENCE, work).await {
                Ok(Ok(())) => {}
                failed => tracing::debug!(?failed, "can't answer who asks for the metrics"),
            }
        };
        let (mut running, mut closers) = (FuturesUnordered::new(), VecDeque::new());
        loop {
            let accepted = {
                // Meanwhile it answers those that are there
                let work = async {
                    while running.next().await.is_some() {}
                    pending::<Infallible>().await
                };
                match select(pin!(self.0.accept()), pin!(work)).await {
                    Either::Left((accepted, _)) => accepted,
                    Either::Right((never, _)) => match never {},
                }
            };
            let stream = match accepted {
                Ok((stream, _)) => stream,
                Err(error) => {
                    tracing::debug!(%error, "can't accept a connection for the metrics");
                    compio::time::sleep(RETRY_AFTER).await;
                    continue;
                }
            };
            let (closer, closed) = oneshot::channel::<Infallible>();
            closers.retain(|closer: &oneshot::Sender<_>| !closer.is_canceled());
            if closers.len() == CONNECTIONS {
                closers.pop_front();
            }
            closers.push_back(closer);
            running.push(async { _ = select(pin!(answer(stream)), closed).await });
        }
    }
}

#[cfg(test)]
#[path = "tests/listener.rs"]
mod tests;
