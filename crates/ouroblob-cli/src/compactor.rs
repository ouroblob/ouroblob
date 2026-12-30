use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::Runtime;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_trust::Trust;

use crate::compactor_config::CompactorConfig;
use crate::error::Error;
use crate::logs;
use crate::metrics::Shown;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_possible;

/// How long to wait for the cluster state when it stops.
const PATIENCE: Duration = Duration::from_secs(10);

/// Runs a compactor until a signal stops it. An error is why it can't start.
pub(crate) fn run(config: &CompactorConfig) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    let shown = Shown::new();
    let compactor = run_compactor(config.oxia(), config.trust(), config.compactor(), &shown);
    runtime.block_on(logs::write_while(shown.serve_while(config.metrics(), compactor)))
}

async fn run_compactor(
    oxia: OxiaOptions,
    trust: Trust,
    options: CompactorOptions,
    shown: &Shown,
) -> Result<(), Error> {
    let mut stop = pin!(stop_signal());
    // It has no id, so it never has to wait for another process here
    let connect = until_possible(Duration::ZERO, async || Ok(OxiaMeta::connect(oxia.clone()).await?));
    let Some(meta) = unless_stopped(stop.as_mut(), connect).await? else { return Ok(()) };
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust);
    let compactor = Compactor::new(OxiaCatalog::new(meta.clone()), meta.clone(), nodes, options)?;
    let compactor = Rc::new(compactor);
    let of_page = compactor.clone();
    // Also while another one works, as it takes over then
    shown.set(move |page| of_page.metrics(page), || Ok(()));
    let result = unless_stopped(stop, async {
        compactor.run().await;
        Ok(())
    });
    let result = result.await;
    shown.stop();
    // Another one can go on at once
    match compio::time::timeout(PATIENCE, meta.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "can't give up the claim"),
        Err(_) => tracing::warn!("can't give up the claim: no answer"),
    }
    result.map(drop)
}
