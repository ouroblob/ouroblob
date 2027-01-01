use std::net::TcpListener;
use std::sync::OnceLock;

use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::IsCa;
use rcgen::KeyPair;

use crate::server::Server;
use crate::server::start;

/// An Oxia server that only lets in who has a certificate of its CA, and a token.
pub struct Secured {
    /// Its CA. This and the rest is PEM.
    pub ca: String,
    /// A certificate that it accepts.
    pub certificate: String,
    /// The key of that certificate.
    pub key: String,
    server: Server,
}

impl Secured {
    /// A token that it accepts until the year 2100. Nobody has the key any more that has signed
    /// it.
    pub const TOKEN: &str = include_str!("secured/token.jwt");
    /// A token with the same signature, but for another service.
    pub const WRONG_TOKEN: &str = include_str!("secured/token-of-another.jwt");

    /// Where it listens.
    pub fn address(&self) -> &str {
        &self.server.address
    }
}

/// Returns an Oxia server with TLS and a login that all tests of this process share, like
/// [`address`](crate::address). It needs a moment after this until it takes requests. It has two
/// namespaces, `default` and `users`.
///
/// # Panics
///
/// When the server can't be started, such as on a machine without Docker.
pub fn secured() -> &'static Secured {
    static SERVER: OnceLock<Secured> = OnceLock::new();
    SERVER.get_or_init(|| {
        let new_key = || KeyPair::generate().expect("a key");
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, new_key()).expect("signs it");
        let key = new_key();
        let params = CertificateParams::new(["127.0.0.1".to_owned()]).expect("an address");
        let certificate = params.signed_by(&key, &ca).expect("signs it").pem();
        let (ca, key) = (ca.pem(), key.serialize_pem());

        // It tells the clients its address, so the port must be known before
        let port = TcpListener::bind("127.0.0.1:0").and_then(|listener| listener.local_addr());
        let port = port.expect("a free port").port();
        let cluster = format!(
            "namespaces: [{{name: default, initialShardCount: 2, replicationFactor: 1}}, \
                          {{name: users, initialShardCount: 3, replicationFactor: 1}}]\n\
             servers: [{{public: \"127.0.0.1:{port}\", internal: \"localhost:6649\"}}]\n"
        );
        let login = r#"{"issuers": {"https://ouroblob.test": {"allowedAudiences": "oxia", "staticKeyFile": "/test/token.pub"}}}"#;
        // Only this one can have TLS and a login, and it needs a coordinator
        let run = format!(
            "oxia coordinator --conf /test/cluster.yaml --internal-addr 0.0.0.0:6652 \
             --metrics-addr 0.0.0.0:8081 &\n\
             exec oxia server --tls-cert-file /test/tls.crt --tls-key-file /test/tls.key \
             --tls-trusted-ca-file /test/ca.crt --tls-client-auth \
             --auth-provider-name oidc --auth-provider-params '{login}'"
        );
        let files = [
            ("/test/cluster.yaml", cluster),
            ("/test/ca.crt", ca.clone()),
            ("/test/tls.crt", certificate.clone()),
            ("/test/tls.key", key.clone()),
            ("/test/token.pub", include_str!("secured/token.pub").to_owned()),
        ];
        Secured { ca, certificate, key, server: start(&run, &files, port) }
    })
}
