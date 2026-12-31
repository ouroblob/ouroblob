use std::time::Duration;

use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;

use crate::objects::Client;
use crate::objects::Error;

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
    /// What it shows to Oxia to be let in.
    pub token: Option<OxiaToken>,
    /// Without it, the connection to Oxia isn't encrypted.
    pub tls: Option<OxiaTls>,
}

impl OxiaClient {
    /// Connects to a cluster.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached.
    pub async fn connect(options: ClientOptions) -> Result<Self, Error> {
        let ClientOptions { address, namespace, zone, token, tls } = options;
        let options = OxiaOptions { address, namespace, session_timeout: SESSION_TIMEOUT, token, tls };
        let meta = OxiaMeta::connect(options).await?;
        Ok(Self::new(OxiaCatalog::new(meta.clone()), meta, &zone))
    }
}
