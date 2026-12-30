use std::time::Duration;

use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;

use crate::Client;
use crate::Error;

/// A client that finds everything in Oxia.
pub type OxiaClient = Client<OxiaCatalog, OxiaMeta>;

/// It claims nothing, so nobody waits for the end of its session.
const SESSION_TIMEOUT: Duration = Duration::from_secs(10);

/// Where a client finds the cluster.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientOptions {
    /// The address of the Oxia service, a host and a port such as `localhost:6648`.
    pub address: String,
    /// The Oxia namespace of the cluster.
    pub namespace: String,
    /// The zone that the client is in, or empty. It reads from nodes there if it can.
    pub zone: String,
}

impl OxiaClient {
    /// Connects to a cluster.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached.
    pub async fn connect(options: ClientOptions) -> Result<Self, Error> {
        let ClientOptions { address, namespace, zone } = options;
        let meta =
            OxiaMeta::connect(OxiaOptions { address, namespace, session_timeout: SESSION_TIMEOUT }).await?;
        Ok(Self::new(OxiaCatalog::new(meta.clone()), meta, &zone))
    }
}
