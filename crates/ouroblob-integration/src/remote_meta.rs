use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob_meta::Claim;
use ouroblob_meta::Error;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::Setting;
use ouroblob_meta::SettingValue;
use ouroblob_meta::ShelfRecord;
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
}

impl RemoteMeta {
    /// While `lossy` is set, half of the calls fail: the question gets lost, or the
    /// answer, after the store has done its part.
    pub fn new(meta: MemoryMeta, lossy: Rc<Cell<bool>>) -> Self {
        Self { meta, lossy, unanswered: Rc::default() }
    }

    /// Answers no claims of these shelves from now on, but those of all others.
    /// It is the same for all clones.
    pub fn leave_unanswered(&self, shelves: &[ShelfId]) {
        self.unanswered.replace(shelves.to_vec());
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
    async fn register_shelf(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        self.ask(self.meta.register_shelf(shelf)).await
    }

    async fn find_shelf(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.ask(self.meta.find_shelf(uuid)).await
    }

    async fn set_shelf_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.ask(self.meta.set_shelf_state(uuid, from, to)).await
    }

    async fn claim_shelf(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        let unanswered = self.unanswered.borrow().contains(&shelf);
        if unanswered {
            sleep(TIME_LIMIT).await;
            return Err(Error::Unreachable("no answer".into()));
        }
        self.ask(self.meta.claim_shelf(shelf, node)).await
    }

    async fn claim_node(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.ask(self.meta.claim_node(node, record)).await
    }

    async fn report_shelf(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.ask(self.meta.report_shelf(shelf, stats)).await
    }

    async fn report_node(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.ask(self.meta.report_node(node, stats)).await
    }

    async fn setting<T: SettingValue>(&self, setting: Setting<T>) -> Result<T, Error> {
        self.ask(self.meta.setting(setting)).await
    }

    async fn init(&self) -> Result<(), Error> {
        self.ask(self.meta.init()).await
    }

    async fn set_setting<T: SettingValue>(&self, setting: Setting<T>, value: T) -> Result<(), Error> {
        self.ask(self.meta.set_setting(setting, value)).await
    }

    async fn close(&self) -> Result<(), Error> {
        self.ask(self.meta.close()).await
    }
}
