use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::select;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::GrpcNodes;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_metrics::Page;

use crate::compactor_config::CompactorConfig;
use crate::error::Error;
use crate::follow::follow;
use crate::logs;
use crate::metrics::Shown;
use crate::metrics::certificate_for_oxia;
use crate::metrics::certificates;
use crate::stop::Hangups;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_possible;

/// How long to wait for the cluster state when it stops.
const PATIENCE: Duration = Duration::from_secs(10);

/// Runs a compactor until a signal stops it. An error is why it can't start.
/// Meanwhile, it follows the config at `path`.
pub(crate) fn run(runtime: &Runtime, path: &Path, config: CompactorConfig) -> Result<(), Error> {
    let (shown, metrics) = (Shown::new(), config.metrics());
    let work = run_compactor(path, config, &shown);
    runtime.block_on(logs::write_while(shown.serve_while(metrics, work)))
}

async fn run_compactor(path: &Path, config: CompactorConfig, shown: &Shown) -> Result<(), Error> {
    let (oxia, trust, options) = (config.oxia(), config.trust()?, config.compactor());
    let mut stop = pin!(stop_signal());
    let hangups = Hangups::new();
    // It has no id, so it never has to wait for another process here
    let connect = until_possible(Duration::ZERO, async || Ok(OxiaMeta::connect(oxia.clone()).await?));
    let Some(meta) = unless_stopped(stop.as_mut(), connect).await? else { return Ok(()) };
    let nodes = GrpcNodes::new(meta.clone()).with_trust(trust.clone());
    let compactor = Compactor::new(OxiaCatalog::new(meta.clone()), meta.clone(), nodes, options)?;
    let (compactor, archive) = match config.archive() {
        Some(archive) => {
            let running = (archive.bucket.clone(), archive.prefix.clone());
            (compactor.with_archive(archive).await?, Some(running))
        }
        None => (compactor, None),
    };
    let compactor = Rc::new(compactor);
    let of_page = compactor.clone();
    // Also while another one works, as it takes over then
    let of_trust = trust.clone();
    let for_oxia = certificate_for_oxia(&oxia);
    let of_oxia = for_oxia.clone();
    let write = move |page: &mut Page| {
        of_page.metrics(page);
        certificates(page, &[("cluster", of_trust.validity()), of_oxia.clone()]);
    };
    shown.set(write, || Ok(()));
    let follow = follow(
        path,
        config,
        hangups,
        |access| access.apply(&trust),
        async || CompactorConfig::read(path).await,
        |config| config.apply(&trust, &oxia, archive.as_ref()),
        || vec![("cluster", trust.validity()), for_oxia.clone()],
    );
    let result = unless_stopped(stop, async {
        select(pin!(compactor.run()), pin!(follow)).await;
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
