//! What an operator does at the end of an upgrade.

use std::path::Path;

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

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Raises the format of the cluster to that of this version, unless something older still runs.
/// Returns what to tell about it.
pub(crate) fn finish(runtime: &Runtime, config: &Path) -> Result<String, Error> {
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await.map_err(ouroblob_node::Error::from)?;
        let finish = async {
            let format = meta.config_get(CLUSTER_FORMAT).await?;
            if format >= FORMAT {
                return Ok(Ok(format!("nothing to do: the cluster has format {format} already\n")));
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
            // If a compactor works, it does that itself in a moment
            meta.old_compactors_stop().await?;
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
