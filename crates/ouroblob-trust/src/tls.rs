use std::fmt;
use std::future::poll_fn;
use std::io;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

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
use grpc_compio::transport::TransportSecurity;
use grpc_compio::transport::rustls::RootCertStore;
use grpc_compio::transport::rustls::ServerConfig;
use grpc_compio::transport::rustls::client::verify_server_cert_signed_by_trust_anchor;
use grpc_compio::transport::rustls::crypto::CryptoProvider;
use grpc_compio::transport::rustls::crypto::ring;
use grpc_compio::transport::rustls::pki_types::PrivateKeyDer;
use grpc_compio::transport::rustls::pki_types::UnixTime;
use grpc_compio::transport::rustls::pki_types::pem::PemObject;
use grpc_compio::transport::rustls::server::ParsedCertificate;
use grpc_compio::transport::rustls::server::WebPkiClientVerifier;
use tokio_rustls::TlsAcceptor;
use x509_parser::certificate::X509Certificate;
use x509_parser::prelude::FromDer;
use x509_parser::time::ASN1Time;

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

    /// Fails unless others can trust this now, and it can be used on both sides of a connection.
    fn check(&self) -> Result<(), TlsError> {
        let own = |error| TlsError::Tls(format!("nobody would trust the certificate: {error}"));
        let (chain, roots, provider) = (read(&self.certificate)?, Arc::new(self.roots()?), provider());
        let (certificate, others) = chain.split_first().ok_or_else(|| wrong("there is no certificate"))?;
        let clients = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone());
        let clients = clients.build().map_err(wrong)?;
        clients.verify_client_cert(certificate, others, UnixTime::now()).map_err(own)?;
        let known = provider.signature_verification_algorithms.all;
        let certificate = ParsedCertificate::try_from(certificate).map_err(own)?;
        verify_server_cert_signed_by_trust_anchor(&certificate, &roots, others, UnixTime::now(), known)
            .map_err(own)
    }

    fn roots(&self) -> Result<RootCertStore, TlsError> {
        let mut roots = RootCertStore::empty();
        for root in read(&self.ca)? {
            roots.add(root).map_err(wrong)?;
        }
        Ok(roots)
    }

    /// Returns how a node talks to those who connect with TLS.
    fn server(&self) -> Result<Shown, TlsError> {
        let provider = provider();
        let clients = WebPkiClientVerifier::builder_with_provider(Arc::new(self.roots()?), provider.clone());
        let key = PrivateKeyDer::from_pem_slice(&self.key).map_err(wrong)?;
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(wrong)?
            .with_client_cert_verifier(clients.build().map_err(wrong)?)
            .with_single_cert(read(&self.certificate)?, key)
            .map_err(wrong)?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Shown { config: Arc::new(config), validity: validity(&self.certificate)? })
    }
}

fn wrong(error: impl fmt::Display) -> TlsError {
    TlsError::Tls(error.to_string())
}

fn read(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    CertificateDer::pem_slice_iter(pem).collect::<Result<_, _>>().map_err(wrong)
}

fn provider() -> Arc<CryptoProvider> {
    // The one that the clients use, too, as it needs no compiler for C
    #[allow(deprecated, reason = "it has no post-quantum algorithms")]
    Arc::new(ring::default_provider())
}

/// Returns from when until when a certificate counts, the first one of a PEM file.
///
/// # Errors
///
/// When there is none that can be read.
pub fn validity(pem: &[u8]) -> Result<Range<SystemTime>, TlsError> {
    let chain = read(pem)?;
    let certificate = chain.first().ok_or_else(|| wrong("there is no certificate"))?;
    let (_, certificate) = X509Certificate::from_der(certificate).map_err(wrong)?;
    let time = |time: ASN1Time| {
        UNIX_EPOCH + Duration::from_secs(u64::try_from(time.timestamp()).unwrap_or_default())
    };
    let validity = certificate.validity();
    Ok(time(validity.not_before)..time(validity.not_after))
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
    /// The same certificates, for the side of a node.
    shown: Arc<RwLock<Shown>>,
}

/// What a node shows to those who connect.
#[derive(Clone, Debug)]
struct Shown {
    config: Arc<ServerConfig>,
    /// When its certificate counts.
    validity: Range<SystemTime>,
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
    /// When they can't be read, don't belong together, or others can't trust them now.
    pub fn with_tls(self, certificates: Certificates) -> Result<Self, TlsError> {
        self.with_tls_step(certificates, TlsStep::Only)
    }

    /// Like [`with_tls`](Self::with_tls), but in a cluster that is on its way to it.
    ///
    /// # Errors
    ///
    /// When they can't be read, don't belong together, or others can't trust them now.
    pub fn with_tls_step(self, certificates: Certificates, step: TlsStep) -> Result<Self, TlsError> {
        certificates.check()?;
        self.with_unchecked(certificates, step)
    }

    fn with_unchecked(mut self, certificates: Certificates, step: TlsStep) -> Result<Self, TlsError> {
        let shown = Arc::new(RwLock::new(certificates.server()?));
        let store = Arc::new(CertificateStore::new(certificates.material())?);
        let client = ClientTlsConfig::new().default_roots(false).certificate_provider(store.clone());
        self.tls = Some(Tls { client: TransportSecurity::new(client)?, store, step, shown });
        Ok(self)
    }

    /// Changes the certificates, for all connections from now on. Without TLS, it does nothing.
    ///
    /// # Errors
    ///
    /// When they can't be read, don't belong together, or others can't trust them now. The last ones
    /// stay then.
    pub fn set_certificates(&self, certificates: Certificates) -> Result<(), TlsError> {
        let Some(tls) = &self.tls else { return Ok(()) };
        certificates.check()?;
        let shown = certificates.server()?;
        tls.store.update(certificates.material())?;
        *tls.shown.write().unwrap_or_else(PoisonError::into_inner) = shown;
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

    /// Returns when the certificate counts, if there is one.
    pub fn validity(&self) -> Option<Range<SystemTime>> {
        let shown = self.tls.as_ref()?.shown.read().unwrap_or_else(PoisonError::into_inner);
        Some(shown.validity.clone())
    }

    /// Has a node use TLS with those who connect, if there are certificates.
    ///
    /// # Errors
    ///
    /// When the server can't have that.
    pub fn secure(&self, server: Server) -> Result<Server, TlsError> {
        match &self.tls {
            None => Ok(server),
            Some(Tls { shown, step, .. }) => {
                let (shown, lets_in_all) = (shown.clone(), *step != TlsStep::Only);
                server.handshaker_with(move || Handshaker { shown: shown.clone(), lets_in_all })
            }
        }
    }
}

/// Whether nobody else can read or change what comes over the connection of a call.
pub(crate) fn is_encrypted(call: &Call) -> bool {
    call.extensions().get::<Encrypted>().is_some()
}

/// Marks the calls of a connection with TLS.
#[derive(Clone, Copy)]
struct Encrypted;

/// Lets in those with TLS, and maybe those without it. The first byte tells: that of a handshake is
/// never the first one of HTTP. It logs who gets no connection, which the server itself doesn't.
struct Handshaker {
    shown: Arc<RwLock<Shown>>,
    lets_in_all: bool,
}

/// How long after a warning others are only for those who debug: a part that isn't let in tries
/// again and again.
const QUIET: Duration = Duration::from_secs(60);

fn log_refused(peer: &IncomingConnection, error: &io::Error) {
    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    let from = peer.remote_addr().map(|address| address.to_string()).unwrap_or_default();
    let mut last = LAST.lock().unwrap_or_else(PoisonError::into_inner);
    if last.is_some_and(|last| last.elapsed() < QUIET) {
        return tracing::debug!(from, %error, "refused a connection");
    }
    *last = Some(Instant::now());
    tracing::warn!(from, %error, "refused a connection. Others in the next minute aren't logged");
}

const HANDSHAKE: u8 = 0x16;

impl ServerHandshaker for Handshaker {
    /// Some aren't, and [`Encrypted`] tells the others.
    const AUTH_INFO: AuthInfo = AuthInfo::INSECURE;

    async fn handshake(&self, mut io: BoxedIo, peer: &IncomingConnection) -> io::Result<Handshaken> {
        let mut first = [0];
        poll_fn(|cx| {
            let mut buffer = ReadBuf::new(&mut first);
            ready!(Pin::new(&mut io).poll_read(cx, &mut buffer))?;
            let is_there = !buffer.filled().is_empty();
            Poll::Ready(is_there.then_some(()).ok_or(io::Error::from(io::ErrorKind::UnexpectedEof)))
        })
        .await?;
        let io = Started { first: Some(first[0]), io };
        if first[0] != HANDSHAKE && self.lets_in_all {
            return Ok(Handshaken::new(io));
        }
        let config = self.shown.read().unwrap_or_else(PoisonError::into_inner).config.clone();
        let secured = async {
            if first[0] != HANDSHAKE {
                return Err(io::Error::other("it doesn't use TLS"));
            }
            TlsAcceptor::from(config).accept(io).await
        };
        match secured.await {
            Ok(io) => Ok(Handshaken::new(io).with_extension(Encrypted)),
            Err(error) => {
                log_refused(peer, &error);
                Err(error)
            }
        }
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
