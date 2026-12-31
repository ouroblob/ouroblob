use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use bytes::BytesMut;
use grpc_compio::Code;
use grpc_compio::Request;
use grpc_compio::Status;
use grpc_compio::client::ClientStream;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::server::Call;
use grpc_compio::server::NamedService;
use grpc_compio::server::Service;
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
use crate::tls::is_encrypted;

/// The fewest bytes that a secret can have. Whoever hears a call can try short ones until
/// one fits.
pub const MIN_SECRET: usize = 32;
/// How far the clocks of a caller and a node may be apart.
const MAX_SKEW: Duration = Duration::from_secs(5 * 60);
/// How long a caller believes that a node hasn't started again, since it last heard of it.
const START_AGE: Duration = Duration::from_secs(5);
/// How long it goes on with the same secret at most until it asks again, as there may be a new one.
const SECRET_AGE: Duration = Duration::from_secs(60);
/// How long a node may take to say since when it runs.
const HELLO_WITHIN: Duration = Duration::from_secs(10);

/// When a call was made, in milliseconds since 1970.
const TIME: &str = "ouroblob-time";
/// What no other call has.
const NONCE: &str = "ouroblob-nonce";
/// The start of the node that a call is meant for. Each has another one.
const START: &str = "ouroblob-start";
/// What only those who know a secret can make of a call, or of its answer: one for each
/// secret, with commas between them.
const PROOF: &str = "ouroblob-proof";

/// The service that tells who knows a secret since when the node runs.
const TRUST: &str = "ouroblob.trust.v1.Trust";
const HELLO: &str = "/ouroblob.trust.v1.Trust/Hello";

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
/// A secret is never sent. A caller first asks the node since when it runs. Each call says
/// which start of which node it is meant for and when it was made, and proves that the caller
/// knows a secret. The node takes it only once, and never after another start. All messages
/// and the end of the answer carry a proof, too, in both directions: nobody on the way can
/// change them, leave some out, or put them into another call. With TLS, that does the same
/// for the messages. Without it, others can still read them.
#[derive(Clone, Debug, Default)]
pub struct Trust {
    secrets: Arc<RwLock<Arc<Secrets>>>,
    pub(crate) tls: Option<Tls>,
    /// What the nodes have said last.
    starts: Arc<Mutex<BTreeMap<NodeId, Start>>>,
}

/// A start of a node.
#[derive(Clone)]
struct Start {
    id: Uuid,
    /// The secret that both know.
    secret: Arc<str>,
    /// When the node was last heard of.
    at: Instant,
    /// When it was asked.
    asked: Instant,
}

/// Without the secret.
impl fmt::Debug for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Start").field("id", &self.id).finish_non_exhaustive()
    }
}

impl Trust {
    /// Trusts those with one of these secrets.
    pub fn new(secrets: Secrets) -> Self {
        Self { secrets: Arc::new(RwLock::new(Arc::new(secrets))), ..Self::default() }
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

    /// Lets only those call a node who know a secret. Each start of the node needs a new one.
    pub fn guard(&self, node: NodeId) -> Guard {
        let (start, seen) = (Uuid::new_v4(), RefCell::default());
        Guard(Rc::new(Guarded { trust: self.clone(), node, start, seen }))
    }

    fn starts(&self) -> MutexGuard<'_, BTreeMap<NodeId, Start>> {
        self.starts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Signs the calls to a node. See [`Trust::caller`].
#[derive(Clone, Debug)]
pub struct Caller {
    trust: Trust,
    node: NodeId,
}

impl Caller {
    /// Asks the node since when it runs. Nothing if it doesn't prove that it knows a secret.
    async fn hello(&self, secrets: &Secrets, next: ClientNext<'_>) -> Result<Option<Start>, Status> {
        let nonce = Uuid::new_v4();
        let mut request = Request::new(());
        request.set_timeout(HELLO_WITHIN);
        // Only those who know a secret get something to try others with
        let who = secrets.all().map(|secret| encode(hello_mac(secret, "who", self.node, nonce, None)));
        put(request.metadata_mut(), NONCE, nonce.to_string());
        put(request.metadata_mut(), PROOF, who.collect::<Vec<_>>().join(","));
        let answer = async {
            let stream = next.run(HELLO, request).await?;
            stream.close_send();
            while stream.message().await?.is_some() {}
            Ok::<_, Status>(stream.trailers().unwrap_or_default())
        };
        let answer = match answer.await {
            Ok(answer) => answer,
            // It has no secret, or is of a version that knows nothing of them
            Err(status) if status.code() == Code::Unimplemented => return Ok(None),
            Err(status) if status.code() == Code::Unauthenticated && secrets.insecure => return Ok(None),
            Err(status) => return Err(status),
        };
        let text = |name| answer.get(name).and_then(|value| value.to_str().ok());
        let Some((id, proof)) = text(START).and_then(|id| id.parse().ok()).zip(text(PROOF)) else {
            return Ok(None);
        };
        let is_right =
            |secret: &&str| is_proof(proof, hello_mac(secret, "since", self.node, nonce, Some(id)));
        let secret = secrets.all().find(is_right);
        Ok(secret.map(|secret| {
            let now = Instant::now();
            Start { id, secret: secret.into(), at: now, asked: now }
        }))
    }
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
        let known = self.trust.starts().get(&self.node).cloned().filter(|start| {
            start.at.elapsed() < START_AGE
                && start.asked.elapsed() < SECRET_AGE
                && secrets.all().any(|secret| *secret == *start.secret)
        });
        let start = match known {
            Some(start) => start,
            None => match self.hello(&secrets, next).await? {
                Some(start) => {
                    self.trust.starts().insert(self.node, start.clone());
                    start
                }
                None if secrets.insecure => return next.run(path, request).await,
                None => return Err(not_proven()),
            },
        };
        let (time, nonce) = (now_ms(), Uuid::new_v4());
        let proof = encode(call_mac(&start.secret, path, self.node, start.id, time, nonce));
        for (name, value) in [
            (START, start.id.to_string()),
            (TIME, time.to_string()),
            (NONCE, nonce.to_string()),
            (PROOF, proof),
        ] {
            put(request.metadata_mut(), name, value);
        }
        let stream = next.run(path, request).await?;
        let messages = Messages::new(&start.secret, nonce, self.trust.tls.as_ref().is_some_and(Tls::is_used));
        stream.hook(Asked { trust: self.trust.clone(), node: self.node, messages });
        Ok(stream)
    }
}

/// Lets only those call a node who know a secret. See [`Trust::guard`]. Clones are the same.
#[derive(Clone, Debug)]
pub struct Guard(Rc<Guarded>);

#[derive(Debug)]
struct Guarded {
    trust: Trust,
    node: NodeId,
    /// Tells this start of the node from all others.
    start: Uuid,
    /// The times and nonces of the calls that could come again.
    seen: RefCell<BTreeSet<(u64, Uuid)>>,
}

impl Guard {
    /// Returns what proves the messages of the call, or why it is refused. Nothing if anybody
    /// may call.
    fn check(&self, call: &Call) -> Result<Option<Messages>, Status> {
        let Guarded { trust, node, start, seen } = &*self.0;
        let secrets = trust.secrets();
        let Some(proof) = text(call, PROOF) else {
            let refused = || Status::unauthenticated("the caller must know the secret of the cluster");
            return if secrets.insecure { Ok(None) } else { Err(refused()) };
        };
        let id = |name| text(call, name).and_then(|id| id.parse::<Uuid>().ok());
        let time = text(call, TIME).and_then(|time| time.parse::<u64>().ok());
        let Some(((time, nonce), meant)) = time.zip(id(NONCE)).zip(id(START)) else {
            return Err(Status::unauthenticated("it isn't said when the call was made"));
        };
        let is_right =
            |secret: &&str| is_proof(proof, call_mac(secret, call.path(), *node, meant, time, nonce));
        let Some(secret) = secrets.all().find(is_right) else { return Err(another_secret()) };

        // It is of someone who knows the secret, but it can be an old one that comes again
        if meant != *start {
            let mut status = Status::unavailable("the node has started again since the caller has asked");
            put(status.metadata_mut(), START, start.to_string());
            return Err(status);
        }
        let (now, skew) = (now_ms(), MAX_SKEW.as_millis() as u64);
        if now.abs_diff(time) > skew {
            let apart = Duration::from_millis(now.abs_diff(time)).as_secs();
            return Err(Status::unauthenticated(format!("the clocks are {apart} seconds apart")));
        }
        let mut seen = seen.borrow_mut();
        // Those that are too old by now
        while seen.first().is_some_and(|(time, _)| *time < now.saturating_sub(skew)) {
            seen.pop_first();
        }
        if !seen.insert((time, nonce)) {
            return Err(Status::unauthenticated("the call was made before"));
        }
        Ok(Some(Messages::new(secret, nonce, is_encrypted(call))))
    }
}

impl Interceptor for Guard {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        // It says itself who may ask
        if call.path() == HELLO {
            return next.run(call).await;
        }
        let messages = match self.check(&call) {
            Ok(Some(messages)) => messages,
            Ok(None) => return next.run(call).await,
            Err(status) => return status,
        };
        call.hook(Answered(messages.clone()));
        let mut status = next.run(call).await;
        let proof = encode(messages.end_mac(status.code()));
        put(status.metadata_mut(), PROOF, proof);
        status
    }
}

impl NamedService for Guard {
    const NAME: &'static str = TRUST;
}

/// Tells those who know a secret since when the node runs.
impl Service for Guard {
    async fn call(&self, call: Call) -> Status {
        let Guarded { trust, node, start, .. } = &*self.0;
        let secrets = trust.secrets();
        if call.path() != HELLO || secrets.secret.is_none() {
            return Status::unimplemented("this node has no secret");
        }
        let nonce = text(&call, NONCE).and_then(|nonce| nonce.parse::<Uuid>().ok());
        let Some((nonce, proof)) = nonce.zip(text(&call, PROOF)) else { return another_secret() };
        let is_right = |secret: &&str| is_proof(proof, hello_mac(secret, "who", *node, nonce, None));
        let Some(secret) = secrets.all().find(is_right) else { return another_secret() };
        let mut status = Status::ok("");
        put(status.metadata_mut(), START, start.to_string());
        put(status.metadata_mut(), PROOF, encode(hello_mac(secret, "since", *node, nonce, Some(*start))));
        status
    }
}

/// How many bytes the proof of a message has. It comes after the message.
const TAG: usize = 32;

/// Proves that the messages of a call are those that the other side has sent, all of them, and
/// in their order. Clones count together.
#[derive(Clone)]
struct Messages {
    /// Only the two sides of this call can make it.
    key: Hmac<Sha256>,
    /// TLS does it already for the messages.
    is_encrypted: bool,
    /// How many there were in each direction.
    requests: Rc<Cell<u64>>,
    responses: Rc<Cell<u64>>,
}

impl Messages {
    fn new(secret: &str, nonce: Uuid, is_encrypted: bool) -> Self {
        let key = mac(secret, &format!("ouroblob messages\n{nonce}")).finalize().into_bytes();
        let key = Hmac::new_from_slice(&key).expect("a key can have any length");
        Self { key, is_encrypted, requests: Rc::default(), responses: Rc::default() }
    }

    fn message_mac(&self, kind: &[u8; 8], count: &Cell<u64>, message: &[u8]) -> Hmac<Sha256> {
        count.set(count.get() + 1);
        self.key.clone().chain_update(kind).chain_update(count.get().to_be_bytes()).chain_update(message)
    }

    /// Adds the proof to a message.
    fn seal(&self, kind: &[u8; 8], count: &Cell<u64>, message: Bytes) -> Bytes {
        let mac = self.message_mac(kind, count, &message);
        if self.is_encrypted {
            return message;
        }
        let mut sealed = BytesMut::with_capacity(message.len() + TAG);
        sealed.extend_from_slice(&message);
        sealed.extend_from_slice(&mac.finalize().into_bytes());
        sealed.freeze()
    }

    /// Checks the proof of a message, and returns the message without it.
    fn open(&self, kind: &[u8; 8], count: &Cell<u64>, mut sealed: Bytes) -> Result<Bytes, Status> {
        if self.is_encrypted {
            count.set(count.get() + 1);
            return Ok(sealed);
        }
        let changed = || Status::unauthenticated("a message was changed on its way");
        let tag = sealed.split_off(sealed.len().checked_sub(TAG).ok_or_else(changed)?);
        self.message_mac(kind, count, &sealed).verify_slice(&tag).map_err(|_| changed())?;
        Ok(sealed)
    }

    /// What proves how a call has ended, after how many messages of the node.
    fn end_mac(&self, code: Code) -> Hmac<Sha256> {
        let end = format!("{}\n{}", i32::from(code), self.responses.get());
        self.key.clone().chain_update(b"end     ").chain_update(end)
    }
}

const REQUEST: &[u8; 8] = b"request ";
const RESPONSE: &[u8; 8] = b"response";

/// A call at the side of the caller.
struct Asked {
    trust: Trust,
    node: NodeId,
    messages: Messages,
}

impl CallHook for Asked {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        Ok(self.messages.seal(REQUEST, &self.messages.requests, message))
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        self.messages.open(RESPONSE, &self.messages.responses, message)
    }

    fn on_end(&self, status: &mut Status) {
        let proof = status.metadata().get(PROOF).and_then(|proof| proof.to_str().ok());
        let is_proven = proof.is_some_and(|proof| is_proof(proof, self.messages.end_mac(status.code())));
        {
            let mut starts = self.trust.starts();
            match starts.get_mut(&self.node) {
                Some(start) if is_proven => start.at = Instant::now(),
                // It may have started again, or somebody else is there now
                _ => _ = starts.remove(&self.node),
            }
        }
        // Others don't need a node to say them, or only make the caller ask again
        if !is_proven && matches!(status.code(), Code::Ok | Code::NotFound | Code::DataLoss) {
            *status = not_proven();
        }
    }
}

/// A call at the side of the node.
struct Answered(Messages);

impl CallHook for Answered {
    fn on_request(&self, message: Bytes) -> Result<Bytes, Status> {
        self.0.open(REQUEST, &self.0.requests, message)
    }

    fn on_response(&self, message: Bytes) -> Result<Bytes, Status> {
        Ok(self.0.seal(RESPONSE, &self.0.responses, message))
    }
}

fn not_proven() -> Status {
    Status::unauthenticated("the node hasn't proven that it knows the secret of the cluster")
}

fn another_secret() -> Status {
    Status::unauthenticated("the caller has another secret, or means another node")
}

fn text<'a>(call: &'a Call, name: &str) -> Option<&'a str> {
    call.headers().get(name)?.to_str().ok()
}

fn put(metadata: &mut MetadataMap, name: &'static str, value: String) {
    metadata.insert(name, value.parse().expect("it is ASCII"));
}

fn hello_mac(secret: &str, what: &str, node: NodeId, nonce: Uuid, start: Option<Uuid>) -> Hmac<Sha256> {
    mac(secret, &format!("ouroblob hello {what}\n{node}\n{nonce}\n{}", start.unwrap_or_default()))
}

fn call_mac(secret: &str, path: &str, node: NodeId, start: Uuid, time: u64, nonce: Uuid) -> Hmac<Sha256> {
    mac(secret, &format!("ouroblob call\n{path}\n{node}\n{start}\n{time}\n{nonce}"))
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
