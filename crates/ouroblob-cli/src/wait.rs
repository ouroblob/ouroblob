use std::io::ErrorKind;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::pin::Pin;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;

use futures_util::future::Either;
use futures_util::future::select;

use crate::error::Error;

/// How long to wait before it tries again to reach the cluster state, or to get the id
/// of a node.
const RETRY_EVERY: Duration = Duration::from_secs(3);

/// How long another process may still have a port.
const PORT_HELD: Duration = Duration::from_secs(10);
/// How long to wait before it looks at the port again.
const LOOK_EVERY: Duration = Duration::from_millis(20);

/// Waits until nobody listens at an address, but not for long: after a crash, the system closes
/// the sockets of a process only a moment after its end. Whoever listens there then finds out
/// itself if somebody still does.
pub(crate) async fn until_free(address: SocketAddr) {
    let start = Instant::now();
    let mut is_told = false;
    while start.elapsed() < PORT_HELD
        && let Err(error) = TcpListener::bind(address)
        && error.kind() == ErrorKind::AddrInUse
    {
        if !std::mem::replace(&mut is_told, true) {
            tracing::warn!(%address, "another process still listens there: waits up to 10 s for its end");
        }
        compio::time::sleep(LOOK_EVERY).await;
    }
}

/// Does some work, or drops it and returns nothing once `stop` is done.
pub(crate) async fn unless_stopped<T>(
    stop: Pin<&mut impl Future<Output = Result<(), Error>>>,
    work: impl Future<Output = Result<T, Error>>,
) -> Result<Option<T>, Error> {
    match select(stop, pin!(work)).await {
        Either::Left((stopped, _)) => stopped.map(|()| None),
        Either::Right((done, _)) => done.map(Some),
    }
}

/// Tries again and again while the cluster state can't be reached, and for
/// `claimed_for` while another process has the id of the node: that can be the last
/// one of this node, which has crashed.
pub(crate) async fn until_possible<T>(
    claimed_for: Duration,
    mut attempt: impl AsyncFnMut() -> Result<T, ouroblob_node::Error>,
) -> Result<T, Error> {
    let mut last = None;
    let mut claimed_since = None;
    loop {
        let error = match attempt().await {
            Err(ouroblob_node::Error::Meta(error)) => error,
            result => return Ok(result?),
        };
        let wait_for = match error {
            ouroblob_meta::Error::Unreachable(_) => {
                // The sessions may start anew when it is back
                claimed_since = None;
                "the cluster state"
            }
            // An Oxia that has just started has none for a moment
            ouroblob_meta::Error::NoNamespace { .. } => "the namespace",
            ouroblob_meta::Error::NoCluster { .. } => "the first node",
            ouroblob_meta::Error::NodeClaimed { .. }
                if claimed_since.get_or_insert_with(Instant::now).elapsed() < claimed_for =>
            {
                "the end of the other process, or of its session after a crash"
            }
            _ => return Err(ouroblob_node::Error::from(error).into()),
        };
        let reason = Some(error.to_string());
        if reason != last {
            tracing::warn!(%error, "wait for {wait_for}");
            last = reason;
        }
        compio::time::sleep(RETRY_EVERY).await;
    }
}
