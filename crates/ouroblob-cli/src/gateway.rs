use std::pin::pin;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::pending;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_gateway::Server;
use ouroblob_gateway::ServerOptions;
use ouroblob_gateway::StoreError;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_sdk::BufferBudget;
use ouroblob_sdk::Client;

use crate::error::Error;
use crate::gateway_config::GatewayConfig;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_possible;

/// Runs a gateway until a signal stops it. An error is why it can't start.
pub(crate) fn run(config: &GatewayConfig) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    runtime.block_on(run_gateway(config.oxia(), config.zone().to_owned(), config.buffers(), config.server()))
}

async fn run_gateway(
    oxia: OxiaOptions,
    zone: String,
    buffers: BufferBudget,
    options: ServerOptions,
) -> Result<(), Error> {
    let mut stop = pin!(stop_signal());
    let open = async move || Ok(open_store(&oxia, &zone).await?.with_buffers(buffers.clone()));
    let start = async { Ok(Server::start(options, open).await?) };
    let Some(server) = unless_stopped(stop.as_mut(), start).await? else { return Ok(()) };
    tracing::info!(address = %server.address(), "the gateway runs");
    let result = unless_stopped(stop, pending::<Result<(), _>>()).await;
    server.stop().await;
    result.map(drop)
}

/// Connects to the cluster, and waits for it if it is away.
async fn open_store(oxia: &OxiaOptions, zone: &str) -> Result<Client<OxiaCatalog, OxiaMeta>, StoreError> {
    // It claims nothing, so it never has to wait for another process
    let connect = until_possible(Duration::ZERO, async || Ok(OxiaMeta::connect(oxia.clone()).await?));
    let meta = connect.await.map_err(|error| StoreError::Other(error.into()))?;
    Ok(Client::new(OxiaCatalog::new(meta.clone()), meta, zone))
}
