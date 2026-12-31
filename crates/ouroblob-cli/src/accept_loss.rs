//! How to go on after Oxia has lost records that nobody can put back.

use std::path::Path;

use compio::runtime::Runtime;
use ouroblob_catalog::Guards;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::marks_renew;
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
/// about it.
pub(crate) fn run(runtime: &Runtime, config: &Path) -> Result<String, Error> {
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let renew = async {
            let mut renewed = OxiaCatalog::new(meta.clone()).guards_renew().await?;
            // Those of the users, too
            for namespace in meta.namespace_list().await? {
                if let Some(keys) = meta.namespace_keys(namespace).await? {
                    renewed += marks_renew(&keys, namespace).await?;
                }
            }
            Ok(renewed)
        };
        let renewed = renew.await;
        let closed = meta.close().await;
        let renewed = renewed.map_err(Error::Catalog)?;
        closed?;
        Ok(match renewed {
            0 => "nothing to do: no guards are lost\n".to_owned(),
            _ => "the compactor deletes again what nothing refers to\n".to_owned(),
        })
    })
}
