use std::pin::Pin;
use std::pin::pin;
use std::time::Duration;

use compio::runtime::Runtime;
use compio::signal::unix::signal;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;
use rustix::process::Signal;

use crate::config::Config;
use crate::error::Error;

/// How long to wait before it tries again to reach the cluster state.
const RETRY_EVERY: Duration = Duration::from_secs(3);
/// How long to wait for the cluster state when the start was cut off.
const PATIENCE: Duration = Duration::from_secs(10);

/// Runs a node until a signal stops it. An error is why it can't go on.
pub(crate) fn run(config: &Config) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    runtime.block_on(run_node(config.oxia(), config.node()))
}

async fn run_node(oxia: OxiaOptions, options: NodeOptions) -> Result<(), Error> {
    let mut stop = pin!(stop_signal());
    let connect = until_reachable(async || Ok(OxiaMeta::connect(oxia.clone()).await?));
    let Some(meta) = unless_stopped(stop.as_mut(), connect).await? else { return Ok(()) };
    // Always with the same connection, as one attempt may leave claims to the next
    let start = until_reachable(async || Ctl::start(meta.clone(), options.clone()).await);
    let ctl = match unless_stopped(stop.as_mut(), start).await {
        Ok(Some(ctl)) => ctl,
        stopped => {
            give_up_claims(&meta).await;
            return stopped.map(drop);
        }
    };
    tracing::info!(node = %options.id, "the node runs");
    let result = unless_stopped(stop, async { Err::<(), _>(ctl.run().await.into()) }).await;
    if let Err(error) = ctl.stop().await {
        tracing::warn!(%error, "can't give up the claims");
    }
    result.map(drop)
}

/// Waits for SIGTERM or SIGINT. After that, another one ends the program at once.
async fn stop_signal() -> Result<(), Error> {
    let terminate = pin!(signal(Signal::TERM.as_raw()));
    let interrupt = pin!(signal(Signal::INT.as_raw()));
    let (received, _) = select(terminate, interrupt).await.factor_first();
    received.map_err(Error::Signal)?;
    tracing::info!("stop, as a signal says");
    Ok(())
}

/// Does some work, or drops it and returns nothing once `stop` is done.
async fn unless_stopped<T>(
    stop: Pin<&mut impl Future<Output = Result<(), Error>>>,
    work: impl Future<Output = Result<T, Error>>,
) -> Result<Option<T>, Error> {
    match select(stop, pin!(work)).await {
        Either::Left((stopped, _)) => stopped.map(|()| None),
        Either::Right((done, _)) => done.map(Some),
    }
}

/// Tries again and again while the cluster state can't be reached.
async fn until_reachable<T>(
    mut attempt: impl AsyncFnMut() -> Result<T, ouroblob_node::Error>,
) -> Result<T, Error> {
    let mut last = None;
    loop {
        match attempt().await {
            Err(ouroblob_node::Error::Meta(error @ ouroblob_meta::Error::Unreachable(_))) => {
                let reason = Some(error.to_string());
                if reason != last {
                    tracing::warn!(%error, "wait for the cluster state");
                    last = reason;
                }
            }
            result => return Ok(result?),
        }
        compio::time::sleep(RETRY_EVERY).await;
    }
}

/// Gives up what a start has claimed that didn't come to its end.
async fn give_up_claims(meta: &OxiaMeta) {
    match compio::time::timeout(PATIENCE, meta.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "can't give up the claims"),
        Err(_) => tracing::warn!("can't give up the claims: no answer"),
    }
}
