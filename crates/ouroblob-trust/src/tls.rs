use std::fmt;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use grpc_compio::client::Endpoint;
use grpc_compio::credentials::AuthInfo;
use grpc_compio::server::Call;
use grpc_compio::server::IncomingConnection;
use grpc_compio::server::Server;
use grpc_compio::transport::AsyncRead;
use grpc_compio::transport::AsyncWrite;
use grpc_compio::transport::BoxedIo;
use grpc_compio::transport::Certificate;
use grpc_compio::transport::CertificateDer;
use grpc_compio::transport::CertificateStore;
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::transport::Handshaken;
use grpc_compio::transport::Identity;
use grpc_compio::transport::KeyMaterial;
use grpc_compio::transport::ReadBuf;
use grpc_compio::transport::ServerHandshaker;
use grpc_compio::transport::ServerTlsConfig;
use grpc_compio::transport::TransportSecurity;
use grpc_compio::transport::rustls::RootCertStore;
use grpc_compio::transport::rustls::ServerConfig;
use grpc_compio::transport::rustls::crypto::ring;
use grpc_compio::transport::rustls::pki_types::PrivateKeyDer;
use grpc_compio::transport::rustls::pki_types::pem::PemObject;
use grpc_compio::transport::rustls::server::WebPkiClientVerifier;
use tokio_rustls::TlsAcceptor;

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

    /// Returns how a node talks to those who connect with TLS.
    fn server(&self) -> Result<Arc<ServerConfig>, TlsError> {
        fn wrong(error: impl fmt::Display) -> TlsError {
            TlsError::Tls(error.to_string())
        }
        let read = |pem: &[u8]| CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>();
        let mut roots = RootCertStore::empty();
        for root in read(&self.ca).map_err(wrong)? {
            roots.add(root).map_err(wrong)?;
        }
        // The one that the clients use, too, as it needs no compiler for C
        #[allow(deprecated, reason = "it has no post-quantum algorithms")]
        let provider = Arc::new(ring::default_provider());
        let clients = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone());
        let key = PrivateKeyDer::from_pem_slice(&self.key).map_err(wrong)?;
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(wrong)?
            .with_client_cert_verifier(clients.build().map_err(wrong)?)
            .with_single_cert(read(&self.certificate).map_err(wrong)?, key)
            .map_err(wrong)?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(config))
    }
}

/// How far a cluster is on its way to TLS, so that it never has to stop: each part takes one step
/// after the other, once all of them have done the last one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TlsStep {
    /// A node lets in those with TLS and those without it. Nobody uses it to connect.
    AcceptBoth,
    /// All use it to connect, but a node still lets in those without it.
    Use,
    /// Nobody gets in without it.
    #[default]
    Only,
}

/// How connections are encrypted.
#[derive(Clone, Debug)]
pub(crate) struct Tls {
    store: Arc<CertificateStore>,
    client: TransportSecurity,
    step: TlsStep,
    /// The same certificates, for a node that also lets in those without TLS.
    server: Arc<RwLock<Arc<ServerConfig>>>,
}

impl Tls {
    /// Whether it is used to connect to others.
    pub(crate) fn is_used(&self) -> bool {
        self.step != TlsStep::AcceptBoth
    }
}

impl Trust {
    /// Has all connections use TLS. Both sides show a certificate, and check that of the other.
    ///
    /// # Errors
    ///
    /// When they can't be read, or don't belong together.
    pub fn with_tls(self, certificates: Certificates) -> Result<Self, TlsError> {
        self.with_tls_step(certificates, TlsStep::Only)
    }

    /// Like [`with_tls`](Self::with_tls), but in a cluster that is on its way to it.
    ///
    /// # Errors
    ///
    /// When they can't be read, or don't belong together.
    pub fn with_tls_step(mut self, certificates: Certificates, step: TlsStep) -> Result<Self, TlsError> {
        let server = Arc::new(RwLock::new(certificates.server()?));
        let store = Arc::new(CertificateStore::new(certificates.material())?);
        let client = ClientTlsConfig::new().default_roots(false).certificate_provider(store.clone());
        self.tls = Some(Tls { client: TransportSecurity::new(client)?, store, step, server });
        Ok(self)
    }

    /// Changes the certificates, for all connections from now on. Without TLS, it does nothing.
    ///
    /// # Errors
    ///
    /// When they can't be read, or don't belong together. The last ones stay then.
    pub fn set_certificates(&self, certificates: Certificates) -> Result<(), TlsError> {
        let Some(tls) = &self.tls else { return Ok(()) };
        let server = certificates.server()?;
        tls.store.update(certificates.material())?;
        *tls.server.write().unwrap_or_else(PoisonError::into_inner) = server;
        Ok(())
    }

    /// Returns how to connect to a node, directly whatever the environment says.
    ///
    /// # Errors
    ///
    /// When the address makes no sense.
    pub fn endpoint(&self, address: &str) -> Result<Endpoint, TlsError> {
        let Some(tls) = self.tls.as_ref().filter(|tls| tls.is_used()) else {
            return Ok(Endpoint::from_shared(format!("http://{address}"))?.proxy(None));
        };
        Endpoint::from_shared(format!("https://{address}"))?.proxy(None).transport_security(&tls.client)
    }

    /// How far this is on the way to TLS, if it has certificates.
    pub fn tls_step(&self) -> Option<TlsStep> {
        self.tls.as_ref().map(|tls| tls.step)
    }

    /// Has a node use TLS with those who connect, if there are certificates.
    ///
    /// # Errors
    ///
    /// When the server can't have that.
    pub fn secure(&self, server: Server) -> Result<Server, TlsError> {
        match &self.tls {
            None => Ok(server),
            Some(Tls { store, step: TlsStep::Only, .. }) => {
                server.tls_config(ServerTlsConfig::new().certificate_provider(store.clone()))
            }
            Some(Tls { server: config, .. }) => {
                let config = config.clone();
                server.handshaker_with(move || Both { config: config.clone() })
            }
        }
    }
}

/// Whether nobody else can read or change what comes over the connection of a call.
pub(crate) fn is_encrypted(call: &Call) -> bool {
    call.extensions().get::<Encrypted>().is_some() || call.auth_info() == Some(AuthInfo::TLS)
}

/// Marks the calls of a connection with TLS, if there are also others.
#[derive(Clone, Copy)]
struct Encrypted;

/// Lets in those with TLS and those without it. The first byte tells: that of a handshake is never
/// the first one of HTTP.
struct Both {
    config: Arc<RwLock<Arc<ServerConfig>>>,
}

const HANDSHAKE: u8 = 0x16;

impl ServerHandshaker for Both {
    /// Some aren't, and [`Encrypted`] tells the others.
    const AUTH_INFO: AuthInfo = AuthInfo::INSECURE;

    async fn handshake(&self, mut io: BoxedIo, _: &IncomingConnection) -> io::Result<Handshaken> {
        let mut first = [0];
        poll_fn(|cx| {
            let mut buffer = ReadBuf::new(&mut first);
            ready!(Pin::new(&mut io).poll_read(cx, &mut buffer))?;
            let is_there = !buffer.filled().is_empty();
            Poll::Ready(is_there.then_some(()).ok_or(io::Error::from(io::ErrorKind::UnexpectedEof)))
        })
        .await?;
        let io = Started { first: Some(first[0]), io };
        if first[0] != HANDSHAKE {
            return Ok(Handshaken::new(io));
        }
        let config = self.config.read().unwrap_or_else(PoisonError::into_inner).clone();
        Ok(Handshaken::new(TlsAcceptor::from(config).accept(io).await?).with_extension(Encrypted))
    }
}

/// A connection whose first byte was read already.
struct Started {
    first: Option<u8>,
    io: BoxedIo,
}

impl AsyncRead for Started {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buffer.remaining() > 0
            && let Some(first) = self.first.take()
        {
            buffer.put_slice(&[first]);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Started {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
#[path = "tests/tls.rs"]
mod tests;
