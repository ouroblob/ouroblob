use std::fmt;
use std::sync::Arc;

use grpc_compio::client::Endpoint;
use grpc_compio::transport::Certificate;
use grpc_compio::transport::CertificateStore;
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::transport::Identity;
use grpc_compio::transport::KeyMaterial;
use grpc_compio::transport::ServerTlsConfig;
use grpc_compio::transport::TransportSecurity;

use crate::Trust;

/// Why certificates can't be used.
pub use grpc_compio::transport::Error as TlsError;

/// What a part of a cluster shows to the others, and what it trusts, as in PEM files.
#[derive(Clone, PartialEq, Eq)]
pub struct Certificates {
    /// Those who sign the certificates of the cluster. No others count.
    pub ca: Vec<u8>,
    /// The certificate of this part, and what leads from it to one of the CA. It has the
    /// name or the address that others reach it by, if they do.
    pub certificate: Vec<u8>,
    /// Its private key.
    pub key: Vec<u8>,
}

/// Without the key.
impl fmt::Debug for Certificates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Certificates").finish_non_exhaustive()
    }
}

impl Certificates {
    fn material(self) -> KeyMaterial {
        let Self { ca, certificate, key } = self;
        KeyMaterial::new()
            .with_roots(Certificate::from_pem(ca))
            .with_identity(Identity::from_pem(certificate, key))
    }
}

/// How connections are encrypted.
#[derive(Clone, Debug)]
pub(crate) struct Tls {
    store: Arc<CertificateStore>,
    client: TransportSecurity,
}

impl Trust {
    /// Has all connections use TLS. Both sides show a certificate, and check that of the other.
    ///
    /// # Errors
    ///
    /// When they can't be read, or don't belong together.
    pub fn with_tls(mut self, certificates: Certificates) -> Result<Self, TlsError> {
        let store = Arc::new(CertificateStore::new(certificates.material())?);
        let client = ClientTlsConfig::new().default_roots(false).certificate_provider(store.clone());
        self.tls = Some(Tls { client: TransportSecurity::new(client)?, store });
        Ok(self)
    }

    /// Changes the certificates, for all connections from now on. Without TLS, it does nothing.
    ///
    /// # Errors
    ///
    /// When they can't be read, or don't belong together. The last ones stay then.
    pub fn set_certificates(&self, certificates: Certificates) -> Result<(), TlsError> {
        self.tls.iter().try_for_each(|tls| tls.store.update(certificates.clone().material()))
    }

    /// Returns how to connect to a node, directly whatever the environment says.
    ///
    /// # Errors
    ///
    /// When the address makes no sense.
    pub fn endpoint(&self, address: &str) -> Result<Endpoint, TlsError> {
        let Some(tls) = &self.tls else {
            return Ok(Endpoint::from_shared(format!("http://{address}"))?.proxy(None));
        };
        Endpoint::from_shared(format!("https://{address}"))?.proxy(None).transport_security(&tls.client)
    }

    /// Returns how a node talks to those who connect, if it is with TLS.
    pub fn server_tls(&self) -> Option<ServerTlsConfig> {
        let tls = self.tls.as_ref()?;
        Some(ServerTlsConfig::new().certificate_provider(tls.store.clone()))
    }
}

#[cfg(test)]
#[path = "tests/tls.rs"]
mod tests;
