use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use grpc_compio::Code;
use grpc_compio::Request;
use grpc_compio::Status;
use grpc_compio::client::ClientStream;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::Call;
use grpc_compio::service::CallHook;
use grpc_compio::service::ClientInterceptor;
use grpc_compio::service::ClientNext;
use grpc_compio::service::Interceptor;
use grpc_compio::service::Next;
use hmac::Hmac;
use hmac::Mac;
use ouroblob_types::NodeId;
use ouroblob_types::Uuid;
use sha2::Sha256;

use crate::tls::Tls;

/// The fewest bytes that a secret can have. Whoever hears a call can try short ones until
/// one fits.
pub const MIN_SECRET: usize = 32;
/// How far the clocks of a caller and a node may be apart.
const MAX_SKEW: Duration = Duration::from_secs(5 * 60);

/// When a call was made, in milliseconds since 1970.
const TIME: &str = "ouroblob-time";
/// What no other call has.
const NONCE: &str = "ouroblob-nonce";
/// What only those who know a secret can make of a call, or of its answer: one for each
/// secret, with commas between them.
const PROOF: &str = "ouroblob-proof";

/// What the parts of a cluster know, and nobody else.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secrets {
    /// The secret of the cluster, if it has one.
    pub secret: Option<String>,
    /// One that counts as well, as long as some still have it instead of the new one.
    pub old_secret: Option<String>,
    /// Whether those without a secret are trusted, too.
    pub insecure: bool,
}

/// Without the secrets.
impl fmt::Debug for Secrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Secrets").field("insecure", &self.insecure).finish_non_exhaustive()
    }
}

impl Secrets {
    /// Tells whether a node with them can know who calls it, or doesn't have to.
    pub fn can_guard(&self) -> bool {
        self.secret.is_some() || self.insecure
    }

    fn all(&self) -> impl Iterator<Item = &str> {
        self.secret.iter().chain(&self.old_secret).map(String::as_str)
    }
}

/// How the parts of a cluster know each other. Clones share it, also in other threads.
///
/// A secret is never sent. A call says when it was made and to which node, and proves that
/// the caller knows a secret. The node takes each call only once, and proves in its answer
/// that it knows the secret, too. Without TLS, whoever is between the two can still read
/// and change what they send.
#[derive(Clone, Debug, Default)]
pub struct Trust {
    secrets: Arc<RwLock<Arc<Secrets>>>,
    pub(crate) tls: Option<Tls>,
}

impl Trust {
    /// Trusts those with one of these secrets.
    pub fn new(secrets: Secrets) -> Self {
        Self { secrets: Arc::new(RwLock::new(Arc::new(secrets))), tls: None }
    }

    /// Changes the secrets, for all calls from now on.
    pub fn set_secrets(&self, secrets: Secrets) {
        *self.secrets.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(secrets);
    }

    /// Returns the secrets that count now.
    pub fn secrets(&self) -> Arc<Secrets> {
        self.secrets.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Signs the calls to a node, and checks that the answers are from it.
    pub fn caller(&self, node: NodeId) -> Caller {
        Caller { trust: self.clone(), node }
    }

    /// Lets only those call a node who know a secret.
    pub fn guard(&self, node: NodeId) -> Guard {
        Guard { trust: self.clone(), node, started_ms: now_ms(), seen: RefCell::default() }
    }
}

/// Signs the calls to a node. See [`Trust::caller`].
#[derive(Clone, Debug)]
pub struct Caller {
    trust: Trust,
    node: NodeId,
}

impl ClientInterceptor for Caller {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let secrets = self.trust.secrets();
        if secrets.secret.is_none() {
            return next.run(path, request).await;
        }
        let (time, nonce) = (now_ms(), Uuid::new_v4());
        let proofs: Vec<_> =
            secrets.all().map(|secret| encode(call_mac(secret, path, self.node, time, nonce))).collect();
        let metadata = request.metadata_mut();
        for (name, value) in [(TIME, time.to_string()), (NONCE, nonce.to_string()), (PROOF, proofs.join(","))]
        {
            metadata.insert(name, value.parse().expect("it is ASCII"));
        }
        let stream = next.run(path, request).await?;
        stream.hook(Answer { secrets, node: self.node, nonce, is_proven: Cell::new(false) });
        Ok(stream)
    }
}

/// Checks that an answer is from the node that was called.
struct Answer {
    secrets: Arc<Secrets>,
    node: NodeId,
    nonce: Uuid,
    is_proven: Cell<bool>,
}

impl Answer {
    fn check(&self, metadata: &MetadataMap) {
        let Some(proof) = metadata.get(PROOF).and_then(|proof| proof.to_str().ok()) else { return };
        let is_right = |secret| is_proof(proof, answer_mac(secret, self.node, self.nonce));
        if self.secrets.all().any(is_right) {
            self.is_proven.set(true);
        }
    }

    fn is_trusted(&self) -> bool {
        self.is_proven.get() || self.secrets.insecure
    }
}

impl CallHook for Answer {
    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        self.check(metadata);
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        if self.is_trusted() { Ok(message) } else { Err(not_proven()) }
    }

    fn on_end(&self, status: &mut Status) {
        // One without a message has nothing before its end
        self.check(status.metadata());
        // Others don't need a node to say them, or only make the caller ask again
        let matters = matches!(status.code(), Code::Ok | Code::NotFound | Code::DataLoss);
        if matters && !self.is_trusted() {
            *status = not_proven();
        }
    }
}

fn not_proven() -> Status {
    Status::unauthenticated("the node hasn't proven that it knows the secret of the cluster")
}

/// Lets only those call a node who know a secret. See [`Trust::guard`].
#[derive(Debug)]
pub struct Guard {
    trust: Trust,
    node: NodeId,
    /// It doesn't know which calls came before that.
    started_ms: u64,
    /// The times and nonces of the calls that could come again.
    seen: RefCell<BTreeSet<(u64, Uuid)>>,
}

impl Guard {
    /// Returns what the answer proves that this node knows the secret with, or why the
    /// call is refused.
    fn check(&self, call: &Call) -> Result<Option<String>, Status> {
        let secrets = self.trust.secrets();
        let header = |name| call.headers().get(name).and_then(|value| value.to_str().ok());
        let Some(proof) = header(PROOF) else {
            let refused = || Status::unauthenticated("the caller must know the secret of the cluster");
            return if secrets.insecure { Ok(None) } else { Err(refused()) };
        };
        if secrets.secret.is_none() && secrets.insecure {
            return Ok(None);
        }
        let time = header(TIME).and_then(|time| time.parse::<u64>().ok());
        let nonce = header(NONCE).and_then(|nonce| nonce.parse::<Uuid>().ok());
        let Some((time, nonce)) = time.zip(nonce) else {
            return Err(Status::unauthenticated("it isn't said when the call was made"));
        };
        let is_right = |secret: &&str| is_proof(proof, call_mac(secret, call.path(), self.node, time, nonce));
        let Some(secret) = secrets.all().find(is_right) else {
            return Err(Status::unauthenticated("the caller has another secret, or means another node"));
        };

        // It is of someone who knows the secret, but it can be an old one that comes again
        let (now, skew) = (now_ms(), MAX_SKEW.as_millis() as u64);
        if now.abs_diff(time) > skew {
            let apart = Duration::from_millis(now.abs_diff(time)).as_secs();
            return Err(Status::unauthenticated(format!("the clocks are {apart} seconds apart")));
        }
        if time < self.started_ms {
            return Err(Status::unavailable("the call was made before the node has started"));
        }
        let mut seen = self.seen.borrow_mut();
        // Those that are too old by now
        while seen.first().is_some_and(|(time, _)| *time < now.saturating_sub(skew)) {
            seen.pop_first();
        }
        if !seen.insert((time, nonce)) {
            return Err(Status::unauthenticated("the call was made before"));
        }
        Ok(Some(encode(answer_mac(secret, self.node, nonce))))
    }
}

impl Interceptor for Guard {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        let proof = match self.check(&call) {
            Ok(Some(proof)) => proof,
            Ok(None) => return next.run(call).await,
            Err(status) => return status,
        };
        call.hook(Proof(proof.clone()));
        let mut status = next.run(call).await;
        status.metadata_mut().insert(PROOF, proof.parse().expect("it is ASCII"));
        status
    }
}

/// Proves before the first message who answers.
struct Proof(String);

impl CallHook for Proof {
    fn on_response_headers(&self, metadata: &mut MetadataMap) {
        metadata.insert(PROOF, self.0.parse().expect("it is ASCII"));
    }
}

fn call_mac(secret: &str, path: &str, node: NodeId, time: u64, nonce: Uuid) -> Hmac<Sha256> {
    mac(secret, &format!("ouroblob call\n{path}\n{node}\n{time}\n{nonce}"))
}

fn answer_mac(secret: &str, node: NodeId, nonce: Uuid) -> Hmac<Sha256> {
    mac(secret, &format!("ouroblob answer\n{node}\n{nonce}"))
}

fn mac(secret: &str, text: &str) -> Hmac<Sha256> {
    Hmac::new_from_slice(secret.as_bytes()).expect("a key can have any length").chain_update(text)
}

fn encode(mac: Hmac<Sha256>) -> String {
    BASE64_URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

/// Tells whether one of the proofs is this one, and takes the same time whatever is wrong.
fn is_proof(proofs: &str, mac: Hmac<Sha256>) -> bool {
    let mut decoded = proofs.split(',').take(2).filter_map(|proof| BASE64_URL_SAFE_NO_PAD.decode(proof).ok());
    decoded.any(|proof| mac.clone().verify_slice(&proof).is_ok())
}

fn now_ms() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
#[path = "tests/secret.rs"]
mod tests;
