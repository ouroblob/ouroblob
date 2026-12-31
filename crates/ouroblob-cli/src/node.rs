use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_metrics::Page;
use ouroblob_node::Ctl;
use ouroblob_server::Server;
use ouroblob_server::ServerOptions;
use ouroblob_trust::TlsStep;

use crate::config::Config;
use crate::config_file::Access;
use crate::error::Error;
use crate::follow::follow;
use crate::logs;
use crate::metrics::Shown;
use crate::metrics::certificate_for_oxia;
use crate::metrics::certificates;
use crate::stop::Hangups;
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
/// Meanwhile, it follows the config at `path`.
pub(crate) fn run(runtime: &Runtime, path: &Path, config: Config) -> Result<(), Error> {
    let (shown, metrics) = (Shown::new(), config.metrics());
    let work = run_node(path, config, &shown);
    runtime.block_on(logs::write_while(shown.serve_while(metrics, work)))
}

async fn run_node(path: &Path, config: Config, shown: &Shown) -> Result<(), Error> {
    let (oxia, options, trust, listener) = (config.oxia(), config.node(), config.trust()?, config.server());
    let mut stop = pin!(stop_signal());
    let hangups = Hangups::new();
    let for_oxia = certificate_for_oxia(&oxia);
    let claimed_for = oxia.session_timeout + SESSION_GRACE;
    let connect = until_possible(claimed_for, async || Ok(OxiaMeta::connect_or_create(oxia.clone()).await?));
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
    let trusts_all =
        |listener: &ServerOptions| listener.internal_listen.is_some() && trust.secrets().insecure;
    let mut server = None;
    let run = async {
        if let Some(listener) = listener {
            if trusts_all(&listener) {
                warn_of_insecure();
            }
            if matches!(trust.tls_step(), Some(TlsStep::AcceptBoth | TlsStep::Use)) {
                tracing::warn!("those without TLS still get in, as the `step` in `[cluster.tls]` says");
            }
            until_free(listener.listen).await;
            if let Some(address) = listener.internal_listen {
                until_free(address).await;
            }
            server = Some(Server::start(listener, options.id, trust.clone()).await?);
            tracing::info!(address = options.data_address, slots = listener.slots, "serves its users");
        }
        let (of_page, of_ready, of_trust) = (ctl.clone(), ctl.clone(), trust.clone());
        let of_oxia = for_oxia.clone();
        let write = move |page: &mut Page| {
            of_page.metrics(page);
            ouroblob_server::metrics(page);
            certificates(page, &[("cluster", of_trust.validity()), of_oxia.clone()]);
        };
        shown.set(write, move || of_ready.ready());
        tracing::info!(node = %options.id, "the node runs");
        let Some(server) = &mut server else { return Err::<(), Error>(ctl.run().await.into()) };
        match select(pin!(ctl.run()), pin!(server.run(&ctl))).await {
            Either::Left((error, _)) => Err(error.into()),
            Either::Right((error, _)) => Err(error.into()),
        }
    };
    let trust_only = |access: &Access| {
        let was_open = listener.as_ref().is_some_and(trusts_all);
        access.apply(&trust)?;
        if !was_open && listener.as_ref().is_some_and(trusts_all) {
            warn_of_insecure();
        }
        Ok(())
    };
    let follow = follow(
        path,
        config,
        hangups,
        trust_only,
        async || Config::read(path).await,
        |config| config.apply(&trust, &oxia),
        || vec![("cluster", trust.validity()), for_oxia.clone()],
    );
    let run = async {
        match select(pin!(run), pin!(follow)).await {
            Either::Left((ended, _)) => ended,
            Either::Right((never, _)) => match never {},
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

fn warn_of_insecure() {
    tracing::warn!("whoever reaches `internal_listen` can delete data, as `insecure_internal` says");
}

/// Gives up what a start has claimed that didn't come to its end.
async fn give_up_claims(meta: &OxiaMeta) {
    match compio::time::timeout(PATIENCE, meta.close()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "can't give up the claims"),
        Err(_) => tracing::warn!("can't give up the claims: no answer"),
    }
}
