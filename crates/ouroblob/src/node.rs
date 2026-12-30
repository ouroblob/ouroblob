use std::time::Duration;

use compio::runtime::Runtime;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;

use crate::config::Config;
use crate::error::Error;

/// How long to wait before it tries again to reach the cluster state.
const RETRY_EVERY: Duration = Duration::from_secs(3);
/// How long to wait for the cluster state when the start has failed.
const PATIENCE: Duration = Duration::from_secs(10);

/// Runs a node, and returns why it can't go on.
pub(crate) fn run(config: &Config) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    runtime.block_on(run_node(config.oxia(), config.node()))
}

async fn run_node(oxia: OxiaOptions, options: NodeOptions) -> Result<(), Error> {
    let meta = until_reachable(async || Ok(OxiaMeta::connect(oxia.clone()).await?)).await?;
    // Always with the same connection, as one attempt may leave claims to the next
    let ctl = match until_reachable(async || Ctl::start(meta.clone(), options.clone()).await).await {
        Ok(ctl) => ctl,
        Err(error) => {
            give_up_claims(&meta).await;
            return Err(error);
        }
    };
    tracing::info!(node = %options.id, "the node runs");
    let error = ctl.run().await;
    if let Err(error) = ctl.stop().await {
        tracing::warn!(%error, "can't give up the claims");
    }
    Err(error.into())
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
