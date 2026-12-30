use std::cell::Cell;
use std::future::pending;
use std::rc::Rc;

use compio_sim::fs::CrashPoint;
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

/// The cluster state as one process sees it, which counts its operations and can
/// fail one of them, or end the process there. Clones are the same process.
#[derive(Clone, Debug)]
pub struct FaultyMeta {
    meta: MemoryMeta,
    faults: Rc<Faults>,
}

#[derive(Debug, Default)]
struct Faults {
    ops: Cell<u64>,
    /// The number of the operation that is hit, when, and how.
    next: Cell<Option<(u64, CrashPoint, Fault)>>,
    dead: Cell<bool>,
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Fail,
    Die,
}

impl FaultyMeta {
    /// Wraps the cluster state of a process. Nothing fails yet.
    pub fn new(meta: MemoryMeta) -> Self {
        Self { meta, faults: Rc::default() }
    }

    /// Returns the number of operations that were started.
    pub fn ops(&self) -> u64 {
        self.faults.ops.get()
    }

    /// Fails the `n`-th operation from now, before or after the store does it.
    pub fn fail_at(&self, n: u64, point: CrashPoint) {
        self.faults.next.set(Some((self.ops() + n, point, Fault::Fail)));
    }

    /// Ends the process at the `n`-th operation from now, before or after the
    /// store does it. It never gets an answer: see [`until_dead`](crate::until_dead).
    pub fn die_at(&self, n: u64, point: CrashPoint) {
        self.faults.next.set(Some((self.ops() + n, point, Fault::Die)));
    }

    /// Whether the process has ended at an operation.
    pub fn is_dead(&self) -> bool {
        self.faults.dead.get()
    }

    /// Drops everything the process has claimed, as when it has ended.
    pub fn end_session(&self) {
        self.meta.end_session();
    }

    /// Whether the operation that is to be hit is still to come.
    pub fn is_armed(&self) -> bool {
        self.faults.next.get().is_some()
    }

    async fn run<T>(&self, operation: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
        let faults = &self.faults;
        faults.ops.update(|ops| ops + 1);
        let Some((_, point, fault)) = faults.next.get().filter(|(n, ..)| *n == faults.ops.get()) else {
            return operation.await;
        };
        faults.next.set(None);
        if point == CrashPoint::After {
            let _ = operation.await;
        }
        match fault {
            Fault::Fail => Err(Error::Store("the test fails this operation".into())),
            Fault::Die => {
                faults.dead.set(true);
                pending().await
            }
        }
    }
}

impl Meta for FaultyMeta {
    async fn register_shelf(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        self.run(self.meta.register_shelf(shelf)).await
    }

    async fn find_shelf(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.run(self.meta.find_shelf(uuid)).await
    }

    async fn set_shelf_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.run(self.meta.set_shelf_state(uuid, from, to)).await
    }

    async fn claim_shelf(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        self.run(self.meta.claim_shelf(shelf, node)).await
    }

    async fn claim_node(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.run(self.meta.claim_node(node, record)).await
    }

    async fn report_shelf(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.run(self.meta.report_shelf(shelf, stats)).await
    }

    async fn report_node(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.run(self.meta.report_node(node, stats)).await
    }

    async fn setting<T: SettingValue>(&self, setting: Setting<T>) -> Result<T, Error> {
        self.run(self.meta.setting(setting)).await
    }

    async fn init(&self) -> Result<(), Error> {
        self.run(self.meta.init()).await
    }

    async fn set_setting<T: SettingValue>(&self, setting: Setting<T>, value: T) -> Result<(), Error> {
        self.run(self.meta.set_setting(setting, value)).await
    }

    async fn close(&self) -> Result<(), Error> {
        self.run(self.meta.close()).await
    }
}

#[cfg(test)]
#[path = "tests/faulty_meta.rs"]
mod tests;
