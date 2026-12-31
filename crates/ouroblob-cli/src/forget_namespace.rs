//! How to give up a namespace with keys of users.

use std::path::Path;

use compio::runtime::Runtime;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::namespace_give_up;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Has the cluster forget a namespace, whose data the compactor deletes then. Whoever asks must say
/// that this may be deleted, and that its keys may, if there still are some. Returns what to tell
/// about it.
pub(crate) fn run(
    runtime: &Runtime,
    config: &Path,
    name: &str,
    (deletes_data, deletes_keys): (bool, bool),
) -> Result<String, Error> {
    if !deletes_data {
        return Err(Error::DeletesData(name.to_owned()));
    }
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let options = OxiaOptions { namespace: name.to_owned(), ..config.oxia.options() };
        let keys = match OxiaKeys::connect(options, None).await {
            Ok(keys) => Some(keys),
            // Somebody has most likely taken it out of the config of Oxia, and its keys are gone
            Err(MetaError::NoNamespace { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        let given_up = namespace_give_up(&meta, keys.as_ref(), name, deletes_keys).await;
        // Whatever happens to the connections, this is what counts
        if let Some(keys) = keys {
            _ = keys.close().await;
        }
        _ = meta.close().await;
        let id = given_up?;
        Ok(format!(
            "the cluster has forgotten the namespace {name}, with the id {id}. Its data is gone after some days, \
             as with all that is deleted\n"
        ))
    })
}
