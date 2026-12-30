use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_metrics::Page;
use ouroblob_node::Ctl;
use ouroblob_node::NodeOptions;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::Trust;

use crate::config::Config;
use crate::error::Error;
use crate::logs;
use crate::metrics::Shown;
use crate::stop::stop_signal;
use crate::wait::unless_stopped;
use crate::wait::until_free;
use crate::wait::until_possible;

/// How much longer than a session to wait for the id of the node, as Oxia needs a
/// moment to end the session of a process that has crashed.
const SESSION_GRACE: Duration = Duration::from_secs(5);
/// How long to wait for the cluster state when the start was cut off.
const PATIENCE: Duration = Duration::from_secs(10);

/// Runs a node until a signal stops it. An error is why it can't go on.
pub(crate) fn run(config: &Config) -> Result<(), Error> {
    let runtime = Runtime::new().map_err(Error::Runtime)?;
    let shown = Shown::new();
    let node = run_node(config.oxia(), config.node(), config.trust(), config.server(), &shown);
    runtime.block_on(logs::write_while(shown.serve_while(config.metrics(), node)))
}

async fn run_node(
    oxia: OxiaOptions,
    options: NodeOptions,
    trust: Trust,
    listener: Option<ServerOptions>,
    shown: &Shown,
) -> Result<(), Error> {
    let mut stop = pin!(stop_signal());
    let claimed_for = oxia.session_timeout + SESSION_GRACE;
    let connect = until_possible(claimed_for, async || Ok(OxiaMeta::connect(oxia.clone()).await?));
    let Some(meta) = unless_stopped(stop.as_mut(), connect).await? else { return Ok(()) };
    // Always with the same connection, as one attempt may leave claims to the next
    let start = until_possible(claimed_for, async || Ctl::start(meta.clone(), options.clone()).await);
    let ctl = match unless_stopped(stop.as_mut(), start).await {
        Ok(Some(ctl)) => Rc::new(ctl),
        stopped => {
            give_up_claims(&meta).await;
            return stopped.map(drop);
        }
    };
    let mut server = None;
    let run = async {
        if let Some(listener) = listener {
            if listener.internal_listen.is_some() && trust.secrets().insecure {
                tracing::warn!(
                    "whoever reaches `internal_listen` can delete data, as `insecure_internal` says"
                );
            }
            until_free(listener.listen).await;
            if let Some(address) = listener.internal_listen {
                until_free(address).await;
            }
            server = Some(Server::start(listener, options.id, trust).await?);
            tracing::info!(address = options.data_address, slots = listener.slots, "serves its users");
        }
        let (of_page, of_ready) = (ctl.clone(), ctl.clone());
        let write = move |page: &mut Page| {
            of_page.metrics(page);
            ouroblob_server::metrics(page);
        };
        shown.set(write, move || of_ready.ready());
        tracing::info!(node = %options.id, "the node runs");
        let Some(server) = &mut server else { return Err::<(), Error>(ctl.run().await.into()) };
        match select(pin!(ctl.run()), pin!(server.run(&ctl))).await {
            Either::Left((error, _)) => Err(error.into()),
            Either::Right((error, _)) => Err(error.into()),
        }
    };
    let result = unless_stopped(stop, run).await;
    shown.stop();
    if let Some(server) = server
        && let Err(error) = server.stop(&ctl).await
    {
        tracing::warn!(%error, "the service has not stopped cleanly");
    }
    if let Err(error) = ctl.stop().await {
        tracing::warn!(%error, "can't give up the claims");
    }
    result.map(drop)
}

/// Gives up what a start has claimed that didn't come to its end.
async fn give_up_claims(meta: &OxiaMeta) {
    match compio::time::timeout(PATIENCE, meta.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "can't give up the claims"),
        Err(_) => tracing::warn!("can't give up the claims: no answer"),
    }
}
