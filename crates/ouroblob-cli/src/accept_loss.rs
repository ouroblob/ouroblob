//! How to go on after Oxia has lost records that nobody can put back.

use std::path::Path;

use compio::runtime::Runtime;
use ouroblob_catalog::Guards;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::marks_renew;
use ouroblob_meta::namespace_adopt;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Writes the guards again that are lost, so that the compactor deletes again. Returns what to tell
/// about it. With the name of a namespace for the keys of users, it only makes that known again, if
/// the cluster has lost what it knew of it.
pub(crate) fn run(runtime: &Runtime, config: &Path, namespace: Option<&str>) -> Result<String, Error> {
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let renew = async {
            if let Some(name) = namespace {
                let options = OxiaOptions { namespace: name.to_owned(), ..config.oxia.options() };
                let keys = OxiaKeys::connect(options, None).await?;
                let adopted = namespace_adopt(&meta, &keys, name).await;
                keys.close().await?;
                let id = adopted?;
                return Ok(Ok(format!(
                    "the cluster knows the namespace {name} again, with its old id {id}\n"
                )));
            }
            let mut renewed = OxiaCatalog::new(meta.clone()).guards_renew().await?;
            // Those of the users, too
            let mut failed = Vec::new();
            for namespace in meta.namespace_list().await? {
                // One that is gone must not keep the others
                let renew = async {
                    let Some(keys) = meta.namespace_keys(namespace).await? else { return Ok(0) };
                    marks_renew(&keys, namespace).await
                };
                match renew.await {
                    Ok(more) => renewed += more,
                    Err(error) => failed.push(format!("{namespace}: {error}")),
                }
            }
            if !failed.is_empty() {
                return Ok(Err(Error::NamespacesNotAccepted(failed.join("; "))));
            }
            Ok(Ok(match renewed {
                0 => "nothing to do: nothing is missing that shows a loss\n".to_owned(),
                _ => "the compactor deletes again what nothing refers to\n".to_owned(),
            }))
        };
        let told = renew.await;
        let closed = meta.close().await;
        let told = told.map_err(Error::Catalog)?;
        closed?;
        told
    })
}
