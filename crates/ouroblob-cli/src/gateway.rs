use std::pin::pin;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::pending;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_gateway::Server;
use ouroblob_gateway::ServerOptions;
use ouroblob_gateway::StoreError;
use ouroblob_meta::MetaCache;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_metrics::Page;
use ouroblob_sdk::BufferBudget;
use ouroblob_sdk::Client;
use ouroblob_sdk::memory;
use ouroblob_trust::Trust;

use crate::error::Error;
use crate::gateway_config::GatewayConfig;
use crate::logs;
use crate::metrics::Shown;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_free;
use crate::wait::until_possible;

/// The most memory for records that all threads together remember. It is a part of the
/// memory of the machine if that is less.
const MAX_CACHE: u64 = 1 << 30;

/// Runs a gateway until a signal stops it. An error is why it can't start.
pub(crate) fn run(config: &GatewayConfig) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    let cache = MetaCache::new((memory() / 20).min(MAX_CACHE));
    let shown = Shown::new();
    let gateway = run_gateway(
        config.oxia(),
        cache,
        config.zone().to_owned(),
        config.trust(),
        config.buffers(),
        config.server(),
        &shown,
    );
    runtime.block_on(logs::write_while(shown.serve_while(config.metrics(), gateway)))
}

async fn run_gateway(
    oxia: OxiaOptions,
    cache: MetaCache,
    zone: String,
    trust: Trust,
    buffers: BufferBudget,
    options: ServerOptions,
    shown: &Shown,
) -> Result<(), Error> {
    let mut stop = pin!(stop_signal());
    let shared = cache.clone();
    let open = async move || {
        let store = open_store(&oxia, &cache, &zone).await?;
        Ok(store.with_buffers(buffers.clone()).with_trust(trust.clone()))
    };
    let start = async {
        until_free(options.address).await;
        Ok(Server::start(options, open).await?)
    };
    let Some(server) = unless_stopped(stop.as_mut(), start).await? else { return Ok(()) };
    let write = move |page: &mut Page| {
        ouroblob_gateway::metrics(page);
        shared.metrics(page);
    };
    shown.set(write, || Ok(()));
    tracing::info!(address = %server.address(), "the gateway runs");
    let result = unless_stopped(stop, pending::<Result<(), _>>()).await;
    shown.stop();
    server.stop().await;
    result.map(drop)
}

/// Connects to the cluster, and waits for it if it is away.
async fn open_store(
    oxia: &OxiaOptions,
    cache: &MetaCache,
    zone: &str,
) -> Result<Client<OxiaCatalog, OxiaMeta>, StoreError> {
    // It claims nothing, so it never has to wait for another process
    let connect = async || Ok(OxiaMeta::connect_with(oxia.clone(), cache.clone()).await?);
    let connect = until_possible(Duration::ZERO, connect);
    let meta = connect.await.map_err(|error| StoreError::Other(error.into()))?;
    Ok(Client::new(OxiaCatalog::new(meta.clone()), meta, zone))
}
