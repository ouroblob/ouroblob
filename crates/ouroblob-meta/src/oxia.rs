use std::time::Duration;

use ::oxia::OxiaClient;
use ::oxia::OxiaError;

use crate::Error;
/// How to reach the cluster state in Oxia.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OxiaOptions {
    /// The address of the Oxia service, such as `localhost:6648`.
    pub address: String,
    /// The Oxia namespace that holds the cluster state.
    pub namespace: String,
    /// How long the claims of a process stay when Oxia doesn't hear from it.
    pub session_timeout: Duration,
}

impl OxiaOptions {
    /// Returns the options for the service at `address`, with the defaults for
    /// the rest: namespace `ouroblob`, and 15 seconds.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            namespace: "ouroblob".to_owned(),
            session_timeout: Duration::from_secs(15),
        }
    }
}

/// The cluster state in Oxia. Clones are the same process.
///
/// It needs a compio runtime.
#[derive(Clone, Debug)]
pub struct OxiaMeta {
    client: OxiaClient,
}

impl OxiaMeta {
    /// Connects to Oxia.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached or doesn't have the namespace.
    pub async fn connect(options: OxiaOptions) -> Result<Self, Error> {
        let client = OxiaClient::builder()
            .service_address(options.address)
            .namespace(options.namespace)
            .session_timeout(options.session_timeout)
            .build()
            .await
            .map_err(store)?;
        Ok(Self { client })
    }

    /// Ends the connection, and with it everything the process has claimed.
    ///
    /// # Errors
    ///
    /// When Oxia can't be told. The claims then end with the session timeout.
    pub async fn close(&self) -> Result<(), Error> {
        self.client.close().await.map_err(store)
    }
}
fn store(error: OxiaError) -> Error {
    Error::Store(Box::new(error))
}
