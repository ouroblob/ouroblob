use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_meta::Claim;
use ouroblob_meta::CompactorStats;
use ouroblob_meta::ConfigKey;
use ouroblob_meta::ConfigValue;
use ouroblob_meta::Error;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfRecords;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStats;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

/// How long to wait for an answer that doesn't come.
const TIME_LIMIT: Duration = Duration::from_secs(30);

/// The cluster state of a process that reaches it over a network: every answer
/// takes a few milliseconds.
#[derive(Clone, Debug)]
pub struct RemoteMeta {
    meta: MemoryMeta,
    /// Whether some of the questions and the answers get lost.
    lossy: Rc<Cell<bool>>,
    /// The shelves that can't be claimed.
    unanswered: Rc<RefCell<Vec<ShelfId>>>,
    slow_release: Rc<Cell<bool>>,
    /// How much later the claims of shelves arrive.
    claim_delay: Rc<Cell<Option<Duration>>>,
    /// The records of shelves that it remembers.
    remembered: Rc<RefCell<HashMap<Uuid, ShelfRecord>>>,
}

impl RemoteMeta {
    /// While `lossy` is set, half of the calls fail: the question gets lost, or the
    /// answer, after the store has done its part.
    pub fn new(meta: MemoryMeta, lossy: Rc<Cell<bool>>) -> Self {
        Self {
            meta,
            lossy,
            unanswered: Rc::default(),
            slow_release: Rc::default(),
            claim_delay: Rc::default(),
            remembered: Rc::default(),
        }
    }

    /// Answers no claims of these shelves from now on, but those of all others.
    /// It is the same for all clones.
    pub fn leave_unanswered(&self, shelves: &[ShelfId]) {
        self.unanswered.replace(shelves.to_vec());
    }

    /// Makes the store give up shelves only after 30 seconds, and without an answer. It
    /// is the same for all clones.
    pub fn slow_down_release(&self) {
        self.slow_release.set(true);
    }

    /// Makes the claims of shelves arrive only so much later, when nobody waits for them
    /// any more. It is the same for all clones.
    pub fn delay_claims(&self, delay: Option<Duration>) {
        self.claim_delay.set(delay);
    }

    /// Remembers a record of a shelf, also when it changes. It is the same for all clones.
    pub fn remember(&self, record: ShelfRecord) {
        self.remembered.borrow_mut().insert(record.shelf.uuid, record);
    }

    async fn ask<T>(&self, answer: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        sleep(Duration::from_micros(below(5000))).await;
        self.lose("question")?;
        let answer = answer.await?;
        sleep(Duration::from_micros(below(5000))).await;
        self.lose("answer")?;
        Ok(answer)
    }

    fn lose(&self, what: &str) -> Result<(), Error> {
        let lost = self.lossy.get() && chance(0.3);
        if lost { Err(Error::Store(format!("the {what} got lost").into())) } else { Ok(()) }
    }
}

impl Meta for RemoteMeta {
    async fn shelf_register(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        self.ask(self.meta.shelf_register(shelf)).await
    }

    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        let remembered = self.remembered.borrow().get(&uuid).cloned();
        match remembered {
            Some(record) => Ok(Some(record)),
            None => self.ask(self.meta.shelf_find(uuid)).await,
        }
    }

    async fn shelf_find_fresh(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.ask(self.meta.shelf_find_fresh(uuid)).await
    }

    async fn shelf_records(&self) -> Result<ShelfRecords, Error> {
        self.ask(self.meta.shelf_records()).await
    }

    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.ask(self.meta.shelf_set_state(uuid, from, to)).await
    }

    async fn shelf_replace_state(
        &self,
        uuid: Uuid,
        version: RecordVersion,
        to: ShelfState,
    ) -> Result<bool, Error> {
        self.ask(self.meta.shelf_replace_state(uuid, version, to)).await
    }

    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        let unanswered = self.unanswered.borrow().contains(&shelf);
        if unanswered {
            sleep(TIME_LIMIT).await;
            return Err(Error::Unreachable("no answer".into()));
        }
        if let Some(delay) = self.claim_delay.get() {
            let meta = self.meta.clone();
            let late = async move {
                sleep(delay).await;
                _ = meta.shelf_claim(shelf, node).await;
            };
            compio::runtime::spawn(late).detach();
            sleep(TIME_LIMIT.min(delay)).await;
            return Err(Error::Unreachable("no answer".into()));
        }
        self.ask(self.meta.shelf_claim(shelf, node)).await
    }

    async fn shelf_report(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.ask(self.meta.shelf_report(shelf, stats)).await
    }

    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error> {
        if self.slow_release.get() {
            sleep(TIME_LIMIT).await;
            self.meta.shelf_release(shelf).await?;
            return Err(Error::Unreachable("no answer".into()));
        }
        self.ask(self.meta.shelf_release(shelf)).await
    }

    async fn shelf_claims(&self) -> Result<Vec<ShelfId>, Error> {
        self.ask(self.meta.shelf_claims()).await
    }

    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.ask(self.meta.node_claim(node, record)).await
    }

    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.ask(self.meta.node_report(node, stats)).await
    }

    async fn compactor_claim(&self) -> Result<Claim, Error> {
        self.ask(self.meta.compactor_claim()).await
    }

    async fn compactor_report(&self, stats: CompactorStats) -> Result<(), Error> {
        self.ask(self.meta.compactor_report(stats)).await
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.ask(self.meta.config_get(key)).await
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.ask(self.meta.config_set(key, value)).await
    }

    async fn close(&self) -> Result<(), Error> {
        self.ask(self.meta.close()).await
    }
}
