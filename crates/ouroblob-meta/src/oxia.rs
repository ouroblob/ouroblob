use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::RwLock;
use std::time::Duration;

use ::oxia::Bytes;
use ::oxia::GetResult;
use ::oxia::Notification;
use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use ::oxia::TlsOptions;
use compio::net::TcpStream;
use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use futures_util::StreamExt;
use futures_util::future::join_all;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Stopwatch;
use ouroblob_types::Uuid;

use crate::CLUSTER_FORMAT;
use crate::Claim;
use crate::Cluster;
use crate::CompactorStats;
use crate::ConfigKey;
use crate::ConfigValue;
use crate::Error;
use crate::Meta;
use crate::Namespaces;
use crate::NewShelf;
use crate::Node;
use crate::NodeRecord;
use crate::NodeStats;
use crate::OxiaKeys;
use crate::RecordVersion;
use crate::Records;
use crate::ShelfRecord;
use crate::ShelfRecords;
use crate::ShelfState;
use crate::ShelfStats;
use crate::StoredRecord;
use crate::clock::now_ms;
use crate::config;
use crate::encoding;
use crate::format::FORMAT;
use crate::format::OLDEST_FORMAT;
use crate::key;
use crate::keys::HIDDEN;
use crate::keys::HIDDEN_END;
use crate::keys::Keys;
use crate::marks::marks_lost;
use crate::marks::namespace_given_up;
use crate::marks::namespaces;
use crate::meta_cache::MetaCache;
use crate::meta_cache::Outcome;

/// The secondary index that finds a shelf by its id, with 20 digits.
const SHELF_ID_INDEX: &str = "shelf-id";
/// How long to wait for the service to take a connection.
const REACH_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a list of records may take.
const SCAN_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait before it tries again to listen to the changes.
const LISTEN_AGAIN: Duration = Duration::from_secs(3);
/// How many bytes to remember in a process that doesn't say it.
const CACHE_LIMIT: u64 = 32 << 20;

/// How to reach the cluster state in Oxia.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OxiaOptions {
    /// The address of the Oxia service, a host and a port such as `localhost:6648`.
    pub address: String,
    /// The Oxia namespace that holds the cluster state.
    pub namespace: String,
    /// How long the claims of a process stay when Oxia doesn't hear from it.
    pub session_timeout: Duration,
    /// What this shows to be let in. Whoever sees the connection can read it, unless there is TLS.
    pub token: Option<OxiaToken>,
    /// Without it, nothing is encrypted.
    pub tls: Option<OxiaTls>,
}

/// A token that Oxia knows a program by, such as a JWT. It can change while the program is
/// connected. Clones are the same one.
#[derive(Clone)]
pub struct OxiaToken(Arc<RwLock<String>>);

impl OxiaToken {
    /// Makes one from what is sent to Oxia.
    pub fn new(token: impl Into<String>) -> Self {
        Self(Arc::new(RwLock::new(token.into())))
    }

    /// Shows the other one from now on.
    pub fn set(&self, other: &Self) {
        let token = other.get();
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = token;
    }

    fn get(&self) -> String {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl PartialEq for OxiaToken {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for OxiaToken {}

/// Without the token.
impl fmt::Debug for OxiaToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OxiaToken")
    }
}

/// How to encrypt the connection to Oxia. All of it is PEM.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct OxiaTls {
    /// Whose certificates count: those that the system trusts, or only those of this CA.
    pub ca: Option<String>,
    /// The certificate that this shows, and its key, if Oxia asks for one.
    pub identity: Option<(String, String)>,
}

/// Without the key.
impl fmt::Debug for OxiaTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let has_identity = self.identity.is_some();
        f.debug_struct("OxiaTls").field("ca", &self.ca).field("has_identity", &has_identity).finish()
    }
}

impl OxiaOptions {
    /// Returns the options for the service at `address`, with the defaults for
    /// the rest: namespace `ouroblob`, and 15 seconds, without a token and TLS.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            namespace: "ouroblob".to_owned(),
            session_timeout: Duration::from_secs(15),
            token: None,
            tls: None,
        }
    }
}

/// The cluster state in Oxia. Clones are the same process.
///
/// It needs a compio runtime. When a process ends without [`Self::close`], its
/// claims stay until the session times out, and until then a new process with
/// the same node id is refused.
///
/// It remembers the records that it has read until they change.
/// What another process changes is seen a moment later. If the connection to Oxia
/// is lost, what it remembers is at most 10 seconds old.
#[derive(Clone, Debug)]
pub struct OxiaMeta {
    client: OxiaClient,
    /// Oxia keeps it with every record that goes away with a session. It is
    /// new for each connection, so it tells our own claims from others.
    identity: String,
    options: OxiaOptions,
    /// The namespaces of users that it has connected to.
    users: Rc<RefCell<BTreeMap<Uuid, OxiaKeys>>>,
    /// The keys that this process may have claimed. Some can be lost since.
    claims: Rc<RefCell<BTreeSet<String>>>,
    cache: MetaCache,
    /// The task that tells the cache what has changed, until this is closed or the
    /// last clone is gone.
    listener: Rc<RefCell<Option<JoinHandle<()>>>>,
}

impl OxiaMeta {
    /// Connects to a cluster that is there. It writes nothing: if the name of the namespace is
    /// wrong, it may be one of somebody else.
    ///
    /// # Errors
    ///
    /// [`Error::NoCluster`] before the first node has started. When Oxia can't be reached or doesn't
    /// have the namespace, or the cluster needs a newer version. [`Error::Skipped`] if the last
    /// upgrade isn't finished.
    pub async fn connect(options: OxiaOptions) -> Result<Self, Error> {
        Self::connect_with(options, MetaCache::new(CACHE_LIMIT)).await
    }

    /// Like [`Self::connect`], but shares what it remembers with others. Each thread of a
    /// process needs a connection of its own, and all of them have to use the same cache:
    /// then each sees at once what the others have written.
    ///
    /// # Errors
    ///
    /// Like those of [`Self::connect`].
    pub async fn connect_with(options: OxiaOptions, cache: MetaCache) -> Result<Self, Error> {
        Self::open(options, cache, false).await
    }

    /// Like [`Self::connect`], for a node: if there is no cluster, this begins one. It writes the
    /// default of every config that nobody has set, so that people can see and change it.
    ///
    /// # Errors
    ///
    /// [`Error::NamespaceTaken`] if there is no cluster, but keys of users. Otherwise like those
    /// of [`Self::connect`].
    pub async fn connect_or_create(options: OxiaOptions) -> Result<Self, Error> {
        Self::open(options, MetaCache::new(CACHE_LIMIT), true).await
    }

    async fn open(options: OxiaOptions, cache: MetaCache, may_create: bool) -> Result<Self, Error> {
        let identity = Uuid::new_v4().to_string();
        let client = connect(options.clone(), identity.clone()).await?;
        // Each version writes all configs that it knows. If only the format is lost, it is still a
        // cluster
        let mut format = None;
        for (key, _) in config::defaults() {
            match client.get(&key).await {
                Ok(found) if key == CLUSTER_FORMAT.key() => {
                    format = Some(CLUSTER_FORMAT.decode(Some(value(&found)))?);
                }
                Ok(_) => format = format.or(Some(FORMAT)),
                Err(OxiaError::KeyNotFound) => {}
                Err(error) => return Err(store(error)),
            }
        }
        if let Some(found) = format.filter(|format| *format > FORMAT) {
            return Err(Error::TooOld { found, known: FORMAT });
        }
        if let Some(found) = format.filter(|format| *format < OLDEST_FORMAT) {
            return Err(Error::Skipped { found });
        }
        if format.is_none() {
            if !may_create {
                return Err(Error::NoCluster { namespace: options.namespace });
            }
            if !client.list(HIDDEN, HIDDEN_END).await.map_err(store)?.is_empty() {
                let reason = "it has keys of users, and a cluster needs one of its own";
                return Err(Error::NamespaceTaken { name: options.namespace, reason });
            }
        }
        if may_create {
            for (key, value) in config::defaults() {
                match client.put(key, value).expected_record_not_exists().await {
                    // Somebody has set it already
                    Ok(_) | Err(OxiaError::UnexpectedVersionId) => {}
                    Err(error) => return Err(store(error)),
                }
            }
        }
        let listener = spawn(listen(client.clone(), cache.clone()));
        Ok(Self {
            client,
            identity,
            options,
            users: Rc::default(),
            claims: Rc::default(),
            cache,
            listener: Rc::new(RefCell::new(Some(listener))),
        })
    }

    /// Returns the value of a record, and asks Oxia only if it isn't known.
    async fn get_cached(&self, key: &str) -> Result<Option<Bytes>, Error> {
        let real = async || Ok(self.get(key).await?.map(stored));
        Ok(self.cache.read(key, real).await?.map(|record| record.value))
    }

    async fn get(&self, key: &str) -> Result<Option<GetResult>, Error> {
        self.get_beside(key, key).await
    }

    /// Reads a record that is on the shard of the key `beside`.
    async fn get_beside(&self, key: &str, beside: &str) -> Result<Option<GetResult>, Error> {
        match self.client.get(key).partition_key(beside).await {
            Ok(record) => Ok(Some(record)),
            Err(OxiaError::KeyNotFound) => Ok(None),
            Err(error) => Err(store(error)),
        }
    }

    /// Returns the highest format that the compactor knows, if one works now.
    ///
    /// # Errors
    ///
    /// When Oxia fails.
    pub async fn compactor_format(&self) -> Result<Option<u32>, Error> {
        for key in [key::COMPACTOR, key::OLD_COMPACTOR] {
            // The one that stays is no claim
            if let Some(found) = self.get(key).await?.filter(|found| found.version.session_id.is_some()) {
                return encoding::decode_compactor(key, value(&found)).map(Some);
            }
        }
        Ok(None)
    }

    /// Keeps the compactors of 0.2.0 from ever working again: they know neither the values of users
    /// nor format 3, but one that waits since before the upgrade was finished doesn't notice that. To
    /// them, it looks as if another process was the compactor for good, and they go on waiting.
    ///
    /// Returns false if another process is the compactor in the old way. One of this version does
    /// this itself a moment after the cluster has the format.
    ///
    /// # Errors
    ///
    /// When Oxia fails.
    pub async fn old_compactors_stop(&self) -> Result<bool, Error> {
        loop {
            let found = self.get(key::OLD_COMPACTOR).await?;
            let put = self.client.put(key::OLD_COMPACTOR, encoding::encode_compactor());
            // Without a session, so it stays
            let put = match &found {
                Some(found) if found.version.session_id.is_none() => return Ok(true),
                Some(found) if !self.is_ours(found) => return Ok(false),
                Some(found) => put.expected_version_id(found.version.version_id),
                None => put.expected_record_not_exists(),
            };
            match put.await {
                // Looks again, whoever has written it
                Ok(_) | Err(OxiaError::UnexpectedVersionId) => {}
                Err(error) => return Err(store(error)),
            }
        }
    }

    async fn scan(&self, start: &str, end: &str, limit: usize) -> Result<Vec<GetResult>, Error> {
        let scan = async {
            let mut records = self.client.range_scan(start, end).stream().await?;
            let mut found = Vec::new();
            while found.len() < limit
                && let Some(record) = records.next().await
            {
                found.push(record?);
            }
            Ok(found)
        };
        compio::time::timeout(SCAN_TIMEOUT, scan).await.unwrap_or(Err(OxiaError::Timeout)).map_err(store)
    }

    fn is_ours(&self, record: &GetResult) -> bool {
        record.version.client_identity.as_ref() == Some(&self.identity)
    }

    /// Gives out the next shelf id.
    ///
    /// If the reply to the write is lost, the client may send it again and see
    /// a conflict with itself. The id is then skipped, since nobody can tell
    /// who got it.
    async fn next_shelf_id(&self) -> Result<ShelfId, Error> {
        loop {
            let last = self.get(key::SHELF_SEQUENCE).await?;
            let mut has_any = false;
            if last.is_none() {
                has_any = !self.scan(key::SHELVES, key::SHELVES_END, 1).await?.is_empty();
                for (start, end) in [(key::GUARDS, key::GUARDS_END), (key::EVEN_GUARDS, key::EVEN_GUARDS_END)]
                {
                    let guards = self.scan(start, end, usize::MAX).await?;
                    has_any |= guards.iter().any(|guard| !value(guard).is_empty());
                }
            }
            if has_any {
                // Unless others were just the first: they write it before anything of that
                if self.get(key::SHELF_SEQUENCE).await?.is_none() {
                    return Err(Error::SequenceLost);
                }
                continue;
            }
            let next = encoding::next_shelf_id(key::SHELF_SEQUENCE, last.as_ref().map(value))?;
            let put = self.client.put(key::SHELF_SEQUENCE, encoding::encode_sequence(next));
            let put = match last {
                Some(last) => put.expected_version_id(last.version.version_id),
                None => put.expected_record_not_exists(),
            };
            match put.await {
                Ok(_) => return Ok(next),
                Err(OxiaError::UnexpectedVersionId) => {}
                Err(error) => return Err(store(error)),
            }
        }
    }

    /// Writes a record that goes away with the session, unless it is there.
    /// Returns the record of the other process instead, if one has the key.
    ///
    /// Our own record may belong to a session that is about to end. Whoever needs
    /// the claim to last has to claim again from time to time.
    async fn claim(&self, key: &str, value: Vec<u8>) -> Result<Result<Claim, GetResult>, Error> {
        let value = Bytes::from(value);
        let started = Stopwatch::start();
        let mut claim = Claim::Kept;
        loop {
            match self.get(key).await? {
                Some(record) if self.is_ours(&record) => return Ok(Ok(claim)),
                Some(record) => return Ok(Err(record)),
                // If ours is there later, then it is from the write below
                None => claim = Claim::New,
            }
            // First, since it may be written even if we never get to know
            self.claims.borrow_mut().insert(key.to_owned());
            let put = self.client.put(key, value.clone()).ephemeral().expected_record_not_exists();
            match put.await {
                Ok(_) => return Ok(Ok(claim)),
                // Somebody was faster, or our own write was and its reply was lost
                Err(OxiaError::UnexpectedVersionId) => {}
                // The client starts a new session once its next heartbeat has
                // found out as well.
                Err(OxiaError::SessionExpired) if started.elapsed() < self.options.session_timeout => {
                    compio::time::sleep(self.options.session_timeout / 20).await;
                }
                Err(error) => return Err(store(error)),
            }
        }
    }

    /// Writes stats next to a claim of this process.
    ///
    /// They are on the same shard as the claim. Each shard has a session of its
    /// own, so elsewhere they could go away while the claim stays.
    async fn report(&self, claim: String, value: Vec<u8>) -> Result<(), Error> {
        match self.get(&claim).await? {
            Some(record) if self.is_ours(&record) => {}
            _ => return Err(Error::NotClaimed { key: claim }),
        }
        // Whatever is there is older: nobody else writes it without the claim
        let put = self.client.put(key::stats(&claim), value).partition_key(claim.as_str()).ephemeral();
        match put.await {
            Ok(_) => Ok(()),
            // The claim goes away with the session, if it hasn't already
            Err(OxiaError::SessionExpired) => Err(Error::NotClaimed { key: claim }),
            Err(error) => Err(store(error)),
        }
    }

    /// Deletes all claims of this process, and their stats. One that fails
    /// doesn't keep the others.
    async fn release_all(&self) -> Result<(), Error> {
        let claims: Vec<_> = self.claims.borrow().iter().cloned().collect();
        join_all(claims.iter().map(|claim| self.release(claim))).await.into_iter().collect()
    }

    /// Deletes a claim of this process, and its stats.
    async fn release(&self, claim: &str) -> Result<(), Error> {
        // The stats first, so that there are none without a claim
        self.delete_ours(&key::stats(claim), claim).await?;
        self.delete_ours(claim, claim).await?;
        self.claims.borrow_mut().remove(claim);
        Ok(())
    }

    /// Deletes a record on the shard of the key `beside`, unless it is gone or
    /// another process has written it.
    async fn delete_ours(&self, key: &str, beside: &str) -> Result<(), Error> {
        while let Some(record) = self.get_beside(key, beside).await?
            && self.is_ours(&record)
        {
            let delete = self.client.delete(key).partition_key(beside);
            match delete.expected_version_id(record.version.version_id).await {
                Ok(()) | Err(OxiaError::KeyNotFound) => break,
                // It has changed since, so it may not be ours any more
                Err(OxiaError::UnexpectedVersionId) => {}
                Err(error) => return Err(store(error)),
            }
        }
        Ok(())
    }
}

impl Meta for OxiaMeta {
    async fn shelf_register(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        let key = key::shelf(shelf.uuid);
        let _write = self.cache.begin(&key, false);
        if let Some(found) = self.get(&key).await? {
            return encoding::decode_shelf(&key, shelf.uuid, value(&found));
        }
        let id = self.next_shelf_id().await?;
        let record = ShelfRecord { id, state: ShelfState::Registered, created_ms: now_ms(), shelf };
        let put = self
            .client
            .put(key.as_str(), encoding::encode_shelf(&record, &[]))
            .expected_record_not_exists()
            .secondary_index(SHELF_ID_INDEX, key::digits(id.get()));
        match put.await {
            Ok(_) => Ok(record),
            // Another process registered it first, or our own write did and its
            // reply was lost. Either way the one that is there counts.
            Err(OxiaError::UnexpectedVersionId) => {
                let uuid = record.shelf.uuid;
                let found = self.get(&key).await?.ok_or(Error::UnknownShelf { uuid })?;
                encoding::decode_shelf(&key, uuid, value(&found))
            }
            Err(error) => Err(store(error)),
        }
    }

    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        let key = key::shelf(uuid);
        let found = self.get_cached(&key).await?;
        found.map(|found| encoding::decode_shelf(&key, uuid, &found)).transpose()
    }

    async fn shelf_find_fresh(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        let key = key::shelf(uuid);
        let found = self.get(&key).await?;
        found.map(|found| encoding::decode_shelf(&key, uuid, value(&found))).transpose()
    }

    async fn shelf_records(&self) -> Result<ShelfRecords, Error> {
        let mut shelves = ShelfRecords::default();
        for found in self.scan(key::SHELVES, key::SHELVES_END, usize::MAX).await? {
            match encoding::decode_shelf_record(&found.key, value(&found)) {
                Ok(shelf) => shelves.found.push((shelf, RecordVersion(found.version.version_id))),
                Err(error) => shelves.damaged.push(error),
            }
        }
        shelves.found.sort_by_key(|(shelf, _)| shelf.id);
        Ok(shelves)
    }

    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        let key = key::shelf(uuid);
        let _write = self.cache.begin(&key, false);
        loop {
            let found = self.get(&key).await?.ok_or(Error::UnknownShelf { uuid })?;
            let record = encoding::decode_shelf(&key, uuid, value(&found))?;
            if record.state == to {
                return Ok(());
            }
            if record.state != from {
                return Err(Error::UnexpectedState { uuid, found: record.state });
            }
            let record = ShelfRecord { state: to, ..record };
            // A put replaces the index too, so it has to be there again.
            let put = self
                .client
                .put(key.as_str(), encoding::encode_shelf(&record, value(&found)))
                .expected_version_id(found.version.version_id)
                .secondary_index(SHELF_ID_INDEX, key::digits(record.id.get()));
            match put.await {
                Ok(_) => return Ok(()),
                Err(OxiaError::UnexpectedVersionId) => {}
                Err(error) => return Err(store(error)),
            }
        }
    }

    async fn shelf_replace_state(
        &self,
        uuid: Uuid,
        version: RecordVersion,
        to: ShelfState,
    ) -> Result<bool, Error> {
        let key = key::shelf(uuid);
        let _write = self.cache.begin(&key, false);
        let found = self.get(&key).await?.ok_or(Error::UnknownShelf { uuid })?;
        if found.version.version_id != version.0 {
            return Ok(false);
        }
        let record = ShelfRecord { state: to, ..encoding::decode_shelf(&key, uuid, value(&found))? };
        let put = self
            .client
            .put(key.as_str(), encoding::encode_shelf(&record, value(&found)))
            .expected_version_id(version.0)
            .secondary_index(SHELF_ID_INDEX, key::digits(record.id.get()));
        match put.await {
            Ok(_) => Ok(true),
            Err(OxiaError::UnexpectedVersionId) => Ok(false),
            Err(error) => Err(store(error)),
        }
    }

    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        let key = key::shelf_online(shelf);
        match self.claim(&key, encoding::encode_shelf_online(node)).await? {
            Ok(claim) => Ok(claim),
            Err(other) => {
                let node = encoding::decode_shelf_online(&key, value(&other))?;
                Err(Error::ShelfClaimed { shelf, node })
            }
        }
    }

    async fn shelf_report(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.report(key::shelf_online(shelf), encoding::encode_shelf_stats(stats)).await
    }

    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error> {
        self.release(&key::shelf_online(shelf)).await
    }

    async fn shelf_claims(&self) -> Result<Vec<ShelfId>, Error> {
        let records = self.scan(key::SHELVES_ONLINE, key::SHELVES_ONLINE_END, usize::MAX).await?;
        let ours = records.iter().filter(|record| self.is_ours(record));
        Ok(ours.filter_map(|record| key::online_shelf(&record.key)).collect())
    }

    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        let claim = self.claim(&key::node_online(node), encoding::encode_node(record)).await?;
        claim.map_err(|_| Error::NodeClaimed { node })
    }

    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.report(key::node_online(node), encoding::encode_node_stats(stats)).await
    }

    async fn compactor_claim(&self) -> Result<Claim, Error> {
        let claim = async |key| {
            self.claim(key, encoding::encode_compactor()).await?.map_err(|_| Error::CompactorClaimed)
        };
        if self.config_get(CLUSTER_FORMAT).await? < 3 {
            return claim(key::OLD_COMPACTOR).await;
        }
        // Whoever has worked with the old claim takes the new one before that is gone. So nobody else
        // can begin in between
        let old = self.get(key::OLD_COMPACTOR).await?;
        let is_ours = old.is_some_and(|old| old.version.session_id.is_some() && self.is_ours(&old));
        let taken = if is_ours { Some(claim(key::COMPACTOR).await?) } else { None };
        if !self.old_compactors_stop().await? {
            // It was lost to an old one just now, which may work
            if is_ours {
                self.release(key::COMPACTOR).await?;
            }
            return Err(Error::CompactorClaimed);
        }
        match taken {
            Some(taken) => Ok(taken),
            None => claim(key::COMPACTOR).await,
        }
    }

    async fn compactor_report(&self, stats: CompactorStats) -> Result<(), Error> {
        let value = encoding::encode_compactor_stats(stats);
        self.client.put(key::COMPACTOR_STATS, value).await.map_err(store)?;
        Ok(())
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        let found = self.get_cached(&key.key()).await?;
        key.decode(found.as_deref())
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        let key = key.key();
        let _write = self.cache.begin(&key, false);
        self.client.put(key.as_str(), value.to_string()).await.map_err(store)?;
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        self.listener.take();
        // The client only logs it when it can't end a session, and then the claims
        // would stay
        let released = self.release_all().await;
        // Even then, since it would keep them alive
        let closed = self.client.close().await.map_err(store);
        let users: Vec<_> = self.users.take().into_values().collect();
        join_all(users.iter().map(Keys::close)).await.into_iter().fold(released.and(closed), Result::and)
    }
}

impl Cluster for OxiaMeta {
    async fn node_list(&self) -> Result<Vec<Node>, Error> {
        let real = async || {
            let records = self.scan(key::NODES, key::NODES_END, usize::MAX).await?;
            let records = records.into_iter().map(stored).collect();
            let (key, value) = (key::NODES.to_owned(), encoding::encode_list(records).into());
            // The list has no version of its own, and is forgotten with each change
            Ok(Some(StoredRecord { key, value, version: RecordVersion(0) }))
        };
        let list = self.cache.read(key::NODES, real).await?;
        encoding::decode_nodes(&list.map(|list| list.value).unwrap_or_default())
    }

    async fn shelf_owner(&self, shelf: ShelfId) -> Result<Option<NodeId>, Error> {
        let key = key::shelf_online(shelf);
        let found = self.get_cached(&key).await?;
        found.map(|found| encoding::decode_shelf_online(&key, &found)).transpose()
    }

    async fn shelf_list(&self) -> Result<Vec<(ShelfId, NodeId)>, Error> {
        let records = self.record_scan(key::SHELVES_ONLINE, key::SHELVES_ONLINE_END, usize::MAX).await?;
        encoding::decode_shelves_online(&records)
    }

    async fn shelf_stats_list(&self) -> Result<Vec<(ShelfId, ShelfStats)>, Error> {
        let records = self.record_scan(key::SHELVES_ONLINE, key::SHELVES_ONLINE_END, usize::MAX).await?;
        encoding::decode_shelves_stats(&records)
    }

    async fn compactor_stats(&self) -> Result<Option<CompactorStats>, Error> {
        let key = key::COMPACTOR_STATS;
        let found = self.record_get(key).await?;
        found.map(|found| encoding::decode_compactor_stats(key, &found.value)).transpose()
    }

    async fn store_time(&self) -> Result<u64, Error> {
        let put = self.client.put(key::CLOCK, Vec::new()).await.map_err(store)?;
        Ok(put.version.modified_timestamp)
    }
}

impl Namespaces for OxiaMeta {
    type Keys = OxiaKeys;

    async fn namespace_list(&self) -> Result<Vec<Uuid>, Error> {
        let all: Vec<_> = namespaces(self).await?.into_iter().map(|namespace| namespace.id).collect();
        // Those that were given up, whose names may be those of others by now
        self.users.borrow_mut().retain(|id, _| all.contains(id));
        Ok(all)
    }

    async fn namespace_keys(&self, namespace: Uuid) -> Result<Option<OxiaKeys>, Error> {
        // Their names stay the same for as long as they are known
        if let Some(keys) = self.users.borrow().get(&namespace) {
            return Ok(Some(keys.clone()));
        }
        let mut all = namespaces(self).await?.into_iter();
        let Some(found) = all.find(|found| found.id == namespace) else { return Ok(None) };
        let options = OxiaOptions { namespace: found.name, ..self.options.clone() };
        let keys = OxiaKeys::connect(options, Some(self.identity.clone())).await?;
        // Somebody else may have connected meanwhile
        let mut users = self.users.borrow_mut();
        Ok(Some(users.entry(namespace).or_insert(keys).clone()))
    }

    async fn namespaces_are_whole(&self, namespaces: &BTreeSet<Uuid>) -> Result<bool, Error> {
        for namespace in namespaces {
            let Some(keys) = self.namespace_keys(*namespace).await? else {
                if namespace_given_up(self, *namespace).await? {
                    continue;
                }
                return Ok(false);
            };
            if marks_lost(&keys, *namespace).await? > 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Records for OxiaMeta {
    async fn record_get(&self, key: &str) -> Result<Option<StoredRecord>, Error> {
        self.cache.read_now(key, async || Ok(self.get(key).await?.map(stored))).await
    }

    async fn record_get_dated(&self, key: &str) -> Result<Option<(StoredRecord, u64)>, Error> {
        let found = self.get(key).await?;
        Ok(found.map(|found| {
            let written_ms = found.version.modified_timestamp;
            (stored(found), written_ms)
        }))
    }

    async fn record_get_cached(&self, key: &str) -> Result<Option<Bytes>, Error> {
        self.get_cached(key).await
    }

    fn record_known(&self, key: &str) -> Option<Bytes> {
        self.cache.known(key).map(|record| record.value)
    }

    fn record_forget(&self, key: &str) {
        self.cache.note_changed(key, None);
    }

    async fn record_put(
        &self,
        key: &str,
        value: Vec<u8>,
        expected: Option<RecordVersion>,
    ) -> Result<Option<RecordVersion>, Error> {
        let write = self.cache.begin(key, false);
        let value = Bytes::from(value);
        let put = self.client.put(key, value.clone());
        let put = match expected {
            Some(version) => put.expected_version_id(version.0),
            None => put.expected_record_not_exists(),
        };
        match put.await {
            Ok(put) => {
                let version = RecordVersion(put.version.version_id);
                write.end(Outcome::Is(&StoredRecord { key: key.to_owned(), value, version }));
                Ok(Some(version))
            }
            Err(OxiaError::UnexpectedVersionId) => Ok(None),
            Err(error) => Err(store(error)),
        }
    }

    async fn record_delete(&self, key: &str, expected: RecordVersion) -> Result<bool, Error> {
        let _write = self.cache.begin(key, false);
        match self.client.delete(key).expected_version_id(expected.0).await {
            Ok(()) => Ok(true),
            Err(OxiaError::UnexpectedVersionId | OxiaError::KeyNotFound) => Ok(false),
            Err(error) => Err(store(error)),
        }
    }

    async fn record_scan(&self, start: &str, end: &str, limit: usize) -> Result<Vec<StoredRecord>, Error> {
        let found: Vec<_> = self.scan(start, end, limit).await?.into_iter().map(stored).collect();
        self.cache.note_listed(start, end, limit, &found);
        Ok(found)
    }
}

fn stored(record: GetResult) -> StoredRecord {
    StoredRecord {
        key: record.key,
        value: record.value.unwrap_or_default(),
        version: RecordVersion(record.version.version_id),
    }
}

fn value(record: &GetResult) -> &[u8] {
    record.value.as_deref().unwrap_or_default()
}

/// Tells the cache about every change in Oxia, unless another thread does, and keeps it
/// off while nobody can. It ends once the client is closed.
///
/// The client doesn't tell when it loses a connection: it connects again and goes
/// on with the change after the last one, and until then nothing comes. It only
/// tells when Oxia has already deleted some of the changes in between. So it takes
/// the age limit of the cache to bound how old a record can be.
pub(crate) async fn listen(client: OxiaClient, cache: MetaCache) {
    loop {
        if let Some(listening) = cache.listen() {
            match client.notifications().await {
                Ok(mut changes) => {
                    listening.set_on(true);
                    while let Some(change) = changes.recv().await {
                        match change {
                            Notification::KeyCreated { key, version_id }
                            | Notification::KeyModified { key, version_id } => {
                                cache.note_changed(&key, version_id);
                            }
                            Notification::KeyDeleted { key } => cache.note_changed(&key, None),
                            // Many at once, or some that nobody knows of
                            _ => cache.clear(),
                        }
                    }
                }
                Err(OxiaError::Closed) => return,
                Err(_) => {}
            }
        }
        compio::time::sleep(LISTEN_AGAIN).await;
    }
}

/// Connects to a namespace of Oxia. The records of its sessions say that they are of this identity.
pub(crate) async fn connect(options: OxiaOptions, identity: String) -> Result<OxiaClient, Error> {
    let namespace = options.namespace.clone();
    reach(&options.address).await?;
    let mut client = OxiaClient::builder()
        .service_address(options.address)
        .namespace(options.namespace)
        .session_timeout(options.session_timeout)
        .identity(identity);
    if let Some(token) = options.token {
        client = client.auth_token_provider(move || token.get());
    }
    if let Some(OxiaTls { ca, identity }) = options.tls {
        let mut tls = TlsOptions::new();
        if let Some(ca) = ca {
            tls = tls.trusted_ca_pem(ca);
        }
        if let Some((certificate, key)) = identity {
            tls = tls.identity_pem(certificate, key);
        }
        client = client.tls(tls);
    }
    client.build().await.map_err(|error| match error {
        // It has no error of its own
        error if error.to_string().contains("namespace not found") => Error::NoNamespace { name: namespace },
        error => store(error),
    })
}

/// Fails if nobody listens at the address. The client itself would go on for half
/// a minute, and then not tell why it gave up.
async fn reach(address: &str) -> Result<(), Error> {
    let unreachable = |reason: String| Error::Unreachable(format!("{address}: {reason}").into());
    match compio::time::timeout(REACH_TIMEOUT, TcpStream::connect(address)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(unreachable(error.to_string())),
        Err(_) => Err(unreachable("no answer".to_owned())),
    }
}

pub(crate) fn store(error: OxiaError) -> Error {
    if error.is_retryable() || matches!(error, OxiaError::Timeout) {
        Error::Unreachable(Box::new(error))
    } else {
        Error::Store(Box::new(error))
    }
}

#[cfg(test)]
#[path = "tests/oxia.rs"]
mod tests;
