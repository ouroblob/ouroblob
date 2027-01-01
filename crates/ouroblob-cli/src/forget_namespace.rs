//! How to give up a namespace with keys of users.

use std::path::Path;
use std::time::Duration;

use compio::runtime::Runtime;
use ouroblob_meta::GiveUp;
use ouroblob_meta::GivenUp;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::namespace_give_up;
use ouroblob_meta::namespace_take_back;
use ouroblob_meta::namespaces_closed;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// For how long Oxia must say that it doesn't have the namespace.
const GONE_AFTER: Duration = Duration::from_secs(3 * 60);

/// What to do with the namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Forget {
    /// Whoever asks must say that its data may be deleted, and that its keys may.
    GiveUp { deletes_data: bool, deletes_keys: bool },
    /// Opens it again.
    TakeBack,
}

/// Has the cluster forget a namespace, whose data the compactor deletes then, or takes that back.
/// Returns what to tell about it.
pub(crate) fn run(runtime: &Runtime, config: &Path, name: &str, forget: Forget) -> Result<String, Error> {
    if matches!(forget, Forget::GiveUp { deletes_data: false, .. }) {
        return Err(Error::DeletesData(name.to_owned()));
    }
    runtime.block_on(async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let Forget::GiveUp { deletes_keys, .. } = forget else {
            namespace_take_back(&meta, name).await?;
            return Ok(format!("the namespace {name} can be used again, with all that it had\n"));
        };
        let options = OxiaOptions { namespace: name.to_owned(), ..config.oxia.options() };
        // Without that, it is refused then anyway
        let gone_after = if deletes_keys { GONE_AFTER } else { Duration::ZERO };
        let keys = OxiaKeys::connect_or_gone(&meta, options, gone_after).await?;
        let given_up = namespace_give_up(&meta, keys.as_ref(), name, GiveUp::new(deletes_keys)).await;
        // Programs that run may go on then, but none can start
        let is_closed = given_up.is_err()
            && namespaces_closed(&meta)
                .await
                .is_ok_and(|closed| closed.iter().any(|closed| closed.name == name && !closed.is_deleting));
        // Whatever happens to the connections, this is what counts
        if let Some(keys) = keys {
            _ = keys.close().await;
        }
        _ = meta.close().await;
        let given_up =
            given_up.map_err(|error| if is_closed { Error::StaysClosed(error) } else { error.into() })?;
        Ok(match given_up {
            GivenUp::Closed(left) => format!(
                "nobody can use the namespace {name} any more, but nothing is deleted yet. Run this again in {} \
                 hours to delete it, or with --take-back to open it again\n",
                left.as_secs().div_ceil(60 * 60)
            ),
            GivenUp::Gone(id) => format!(
                "the cluster has forgotten the namespace {name}, with the id {id}. Its data is gone after some \
                 days, as with all that is deleted\n"
            ),
        })
    })
}
