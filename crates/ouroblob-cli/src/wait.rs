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
