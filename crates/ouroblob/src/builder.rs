use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use compio::runtime::spawn;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::MetaCache;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::namespace_open;
use ouroblob_meta::namespace_stay;

use crate::Ouroblob;
use crate::Result;
use crate::objects::BufferBudget;
use crate::objects::Client;

/// How much a client remembers of the state of the cluster, and as much of the keys.
const CACHE_LIMIT: u64 = 32 << 20;

/// How to connect: see [`Ouroblob::builder`].
///
/// The clients of its clones share what they remember of the records, and how much memory they take
/// for data. So a program with several threads makes one, and gives a clone to each thread.
#[derive(Clone, Debug)]
#[must_use = "nothing happens before it connects"]
pub struct Builder {
    cluster: String,
    namespace: String,
    identity: Option<String>,
    session_timeout: Duration,
    zone: String,
    /// What is remembered, by the address of the Oxia and the namespace.
    caches: Arc<Mutex<BTreeMap<(String, String), MetaCache>>>,
    buffers: BufferBudget,
    small_over_streams: bool,
}

impl Builder {
    /// The namespace of Oxia where the cluster keeps its own state, as in the config of its nodes.
    /// Without this, it is `ouroblob`.
    pub fn cluster(self, namespace: impl Into<String>) -> Self {
        Self { cluster: namespace.into(), ..self }
    }

    /// The namespace of Oxia for the keys, which must be another one than that of the cluster. It
    /// has to be there: the config of Oxia's coordinator names it. Without this, it is `default`.
    pub fn namespace(self, namespace: impl Into<String>) -> Self {
        Self { namespace: namespace.into(), ..self }
    }

    /// What others see at the keys that go away with this client. Without this, it is a random text.
    pub fn identity(self, identity: impl Into<String>) -> Self {
        Self { identity: Some(identity.into()), ..self }
    }

    /// How long after a crash the keys stay that go away with this client. Without this, it is 15
    /// seconds.
    pub fn session_timeout(self, timeout: Duration) -> Self {
        Self { session_timeout: timeout, ..self }
    }

    /// The zone that this client is in. It reads from nodes there if it can.
    pub fn zone(self, zone: impl Into<String>) -> Self {
        Self { zone: zone.into(), ..self }
    }

    /// Sends small values over the calls for large ones, to compare the two.
    #[doc(hidden)]
    pub fn small_over_streams(self) -> Self {
        Self { small_over_streams: true, ..self }
    }

    /// Connects to the Oxia of a cluster, at a host and a port such as `oxia:6648`.
    ///
    /// The client has no TLS, no token and no secret of the cluster yet. So Oxia and the nodes must
    /// take connections without them. Data of which all copies are lost can't be read until the
    /// compactor has restored it, while the S3 gateway restores it by itself.
    ///
    /// # Errors
    ///
    /// When Oxia can't be reached or doesn't have the namespaces, the namespace of the keys belongs
    /// to a cluster or was given up, or Oxia has lost some of it.
    ///
    /// If somebody gives up the namespace later, with `ouroblob forget-namespace`, the client closes
    /// itself within seconds, and all that it is asked for fails.
    pub async fn connect(self, address: impl Into<String>) -> Result<Ouroblob> {
        let Self { cluster, namespace, identity, session_timeout, zone, caches, buffers, small_over_streams } =
            self;
        let address = address.into();
        let cache = |namespace: &str| {
            let mut caches = caches.lock().unwrap_or_else(PoisonError::into_inner);
            let cache = caches.entry((address.clone(), namespace.to_owned()));
            cache.or_insert_with(|| MetaCache::new(CACHE_LIMIT)).clone()
        };
        let (cluster_cache, keys_cache) = (cache(&cluster), cache(&namespace));
        let options =
            OxiaOptions { namespace: cluster, session_timeout, ..OxiaOptions::new(address.as_str()) };
        let meta = OxiaMeta::connect_with(options.clone(), cluster_cache).await?;
        let options = OxiaOptions { namespace: namespace.clone(), ..options };
        let keys = OxiaKeys::connect_with(options, identity, keys_cache).await?;
        let id = namespace_open(&meta, &keys, &namespace).await?;
        let client = Client::new(OxiaCatalog::new(meta.clone()), meta.clone(), &zone).with_buffers(buffers);
        client.nodes.has_no_exchange.set(small_over_streams);
        let (ours, theirs) = (meta.clone(), keys.clone());
        let presence = spawn(async move {
            if namespace_stay(&ours, &theirs, &namespace, id).await {
                tracing::error!(namespace, "the namespace was given up, so this client is closed");
            }
        });
        Ok(Ouroblob::new(client, meta, keys, id).with_presence(presence))
    }
}

impl Ouroblob {
    /// Connects to the Oxia of a cluster, at a host and a port such as `oxia:6648`, with what
    /// [`builder`](Self::builder) begins with.
    ///
    /// # Errors
    ///
    /// Like those of [`Builder::connect`].
    pub async fn connect(address: impl Into<String>) -> Result<Self> {
        Self::builder().connect(address).await
    }

    /// Returns the options to connect with.
    ///
    /// ```no_run
    /// # use ouroblob::Ouroblob;
    /// # async fn example() -> ouroblob::Result<()> {
    /// let ouroblob = Ouroblob::builder().namespace("cats").zone("a").connect("oxia:6648").await?;
    /// # ouroblob.close().await
    /// # }
    /// ```
    pub fn builder() -> Builder {
        Builder {
            cluster: "ouroblob".to_owned(),
            namespace: "default".to_owned(),
            identity: None,
            session_timeout: Duration::from_secs(15),
            zone: String::new(),
            caches: Arc::default(),
            buffers: BufferBudget::default(),
            small_over_streams: false,
        }
    }
}
