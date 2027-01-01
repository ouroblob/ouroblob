//! What an operator does at the end of an upgrade.

use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::Runtime;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster;
use ouroblob_meta::FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// How long the compactor may take until it notices that the upgrade is finished.
const WAIT_FOR_COMPACTOR: Duration = Duration::from_secs(60);

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Keeps old compactors from ever working again. Returns false if one still has its claim. One of this
/// version that works notices the new format within some seconds, and gives the old claim up itself.
async fn old_compactors_stop(meta: &OxiaMeta) -> Result<bool, ouroblob_meta::Error> {
    let started = Instant::now();
    loop {
        if meta.old_compactors_stop().await? {
            return Ok(true);
        }
        if started.elapsed() >= WAIT_FOR_COMPACTOR {
            return Ok(false);
        }
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Raises the format of the cluster to that of this version, unless something older still runs.
/// Returns what to tell about it.
pub(crate) fn finish(runtime: &Runtime, config: &Path) -> Result<String, Error> {
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await.map_err(ouroblob_node::Error::from)?;
        let finish = async {
            let format = meta.config_get(CLUSTER_FORMAT).await?;
            let is_done = format >= FORMAT;
            if is_done && old_compactors_stop(&meta).await? {
                return Ok(Ok(format!("nothing to do: the cluster has format {format} already\n")));
            }
            if is_done {
                return Ok(Err(Error::OldCompactor));
            }
            let nodes = meta.node_list().await?.into_iter().filter(|node| node.record.format < FORMAT);
            let mut old: Vec<_> =
                nodes.map(|node| format!("node {} with version {}", node.id, node.record.version)).collect();
            if meta.compactor_format().await?.is_some_and(|format| format < FORMAT) {
                old.push("the compactor".to_owned());
            }
            if !old.is_empty() {
                return Ok(Err(Error::OldParts(old.join(", "))));
            }
            meta.config_set(CLUSTER_FORMAT, FORMAT).await?;
            if !old_compactors_stop(&meta).await? {
                return Ok(Err(Error::OldCompactor));
            }
            Ok::<_, ouroblob_meta::Error>(Ok(format!(
                "the cluster has format {FORMAT} now, instead of {format}: no older version can start any more. \
                 If older gateways, waiting compactors or programs with the SDK still run, stop them now\n"
            )))
        };
        let finished = finish.await;
        let closed = meta.close().await;
        let told = finished.map_err(ouroblob_node::Error::from)??;
        closed.map_err(ouroblob_node::Error::from)?;
        Ok(told)
    })
}
