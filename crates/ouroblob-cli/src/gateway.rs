use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use ouroblob::objects::Client;
use ouroblob::objects::memory;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::MetaCache;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_metrics::Page;
use ouroblob_s3::Server;
use ouroblob_s3::StoreError;
use ouroblob_trust::Trust;

use crate::error::Error;
use crate::follow::follow;
use crate::gateway_config::GatewayConfig;
use crate::logs;
use crate::metrics::Shown;
use crate::metrics::certificate_for_oxia;
use crate::metrics::certificates;
use crate::own_clock::OwnClock;
use crate::stop::Hangups;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_free;
use crate::wait::until_possible;

/// The most memory for records that all threads together remember. It is a part of the
/// memory of the machine if that is less.
const MAX_CACHE: u64 = 1 << 30;

/// Runs a gateway until a signal stops it. An error is why it can't start.
/// Meanwhile, it follows the config at `path`.
pub(crate) fn run(runtime: &Runtime, path: &Path, config: GatewayConfig) -> Result<(), Error> {
    let (shown, metrics) = (Shown::new(), config.metrics());
    let work = run_gateway(path, config, &shown);
    runtime.block_on(logs::write_while(shown.serve_while(metrics, work)))
}

async fn run_gateway(path: &Path, config: GatewayConfig, shown: &Shown) -> Result<(), Error> {
    let cache = MetaCache::new((memory() / 20).min(MAX_CACHE));
    let (oxia, zone, trust) = (config.oxia(), config.zone().to_owned(), config.trust()?);
    let (buffers, options, trusted) = (config.buffers(), config.server(), trust.clone());
    let mut stop = pin!(stop_signal());
    let hangups = Hangups::new();
    let (shared, to_oxia, clock) = (cache.clone(), oxia.clone(), OwnClock::new());
    let clock_of_threads = clock.clone();
    // All threads have the same key, also when it changes
    let archive = config.archive();
    let of_threads = archive.clone();
    let open = async move || {
        let store = open_store(&to_oxia, &cache, &zone, &clock_of_threads).await?;
        let store = store.with_buffers(buffers.clone()).with_trust(trusted.clone());
        match &of_threads {
            Some((bucket, prefix)) => {
                let store = store.with_archive(bucket.clone(), prefix).await;
                store.map_err(|error| StoreError::Other(error.into()))
            }
            None => Ok(store),
        }
    };
    let start = async {
        until_free(options.address).await;
        Ok(Server::start(options, open).await?)
    };
    let Some(server) = unless_stopped(stop.as_mut(), start).await? else { return Ok(()) };
    let server = Rc::new(server);
    let for_oxia = certificate_for_oxia(&oxia);
    let own = move |trust: &Trust, server: &Server| {
        [("cluster", trust.validity()), ("s3", server.validity()), for_oxia.clone()]
    };
    let own_of_page = own.clone();
    let (of_trust, of_server) = (trust.clone(), Rc::downgrade(&server));
    let write = move |page: &mut Page| {
        ouroblob_s3::metrics(page);
        shared.metrics(page);
        clock.metrics(page);
        if let Some(server) = of_server.upgrade() {
            certificates(page, &own_of_page(&of_trust, &server));
        }
    };
    shown.set(write, || Ok(()));
    tracing::info!(address = %server.address(), "the gateway runs");
    let read = async || GatewayConfig::read(path).await;
    let follow = follow(
        path,
        config,
        hangups,
        |access| GatewayConfig::trust_only(access, &trust, &server),
        read,
        |config| config.apply(&trust, &server, &oxia, archive.as_ref()),
        || own(&trust, &server).to_vec(),
    );
    let result = unless_stopped(stop, async { match follow.await {} }).await;
    shown.stop();
    if let Some(server) = Rc::into_inner(server) {
        server.stop().await;
    }
    result.map(|_: Option<()>| ())
}

/// Connects to the cluster, and waits for it if it is away.
async fn open_store(
    oxia: &OxiaOptions,
    cache: &MetaCache,
    zone: &str,
    clock: &Arc<OwnClock>,
) -> Result<Client<OxiaCatalog, OxiaMeta>, StoreError> {
    // It claims nothing, so it never has to wait for another process
    let connect = async || Ok(OxiaMeta::connect_with(oxia.clone(), cache.clone()).await?);
    let connect = until_possible(Duration::ZERO, connect);
    let meta = connect.await.map_err(|error| StoreError::Other(error.into()))?;
    clock.watch(meta.clone());
    Ok(Client::new(OxiaCatalog::new(meta.clone()), meta, zone))
}
