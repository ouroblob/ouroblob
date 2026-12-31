use std::cell::Cell;
use std::future::pending;
use std::rc::Rc;

use compio_sim::fs::CrashPoint;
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
    async fn shelf_register(&self, shelf: NewShelf) -> Result<ShelfRecord, Error> {
        self.run(self.meta.shelf_register(shelf)).await
    }

    async fn shelf_find(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.run(self.meta.shelf_find(uuid)).await
    }

    async fn shelf_find_fresh(&self, uuid: Uuid) -> Result<Option<ShelfRecord>, Error> {
        self.run(self.meta.shelf_find_fresh(uuid)).await
    }

    async fn shelf_records(&self) -> Result<ShelfRecords, Error> {
        self.run(self.meta.shelf_records()).await
    }

    async fn shelf_set_state(&self, uuid: Uuid, from: ShelfState, to: ShelfState) -> Result<(), Error> {
        self.run(self.meta.shelf_set_state(uuid, from, to)).await
    }

    async fn shelf_replace_state(
        &self,
        uuid: Uuid,
        version: RecordVersion,
        to: ShelfState,
    ) -> Result<bool, Error> {
        self.run(self.meta.shelf_replace_state(uuid, version, to)).await
    }

    async fn shelf_claim(&self, shelf: ShelfId, node: NodeId) -> Result<Claim, Error> {
        self.run(self.meta.shelf_claim(shelf, node)).await
    }

    async fn shelf_report(&self, shelf: ShelfId, stats: ShelfStats) -> Result<(), Error> {
        self.run(self.meta.shelf_report(shelf, stats)).await
    }

    async fn shelf_release(&self, shelf: ShelfId) -> Result<(), Error> {
        self.run(self.meta.shelf_release(shelf)).await
    }

    async fn shelf_claims(&self) -> Result<Vec<ShelfId>, Error> {
        self.run(self.meta.shelf_claims()).await
    }

    async fn node_claim(&self, node: NodeId, record: NodeRecord) -> Result<Claim, Error> {
        self.run(self.meta.node_claim(node, record)).await
    }

    async fn node_report(&self, node: NodeId, stats: NodeStats) -> Result<(), Error> {
        self.run(self.meta.node_report(node, stats)).await
    }

    async fn compactor_claim(&self) -> Result<Claim, Error> {
        self.run(self.meta.compactor_claim()).await
    }

    async fn compactor_report(&self, stats: CompactorStats) -> Result<(), Error> {
        self.run(self.meta.compactor_report(stats)).await
    }

    async fn config_get<T: ConfigValue>(&self, key: ConfigKey<T>) -> Result<T, Error> {
        self.run(self.meta.config_get(key)).await
    }

    async fn config_set<T: ConfigValue>(&self, key: ConfigKey<T>, value: T) -> Result<(), Error> {
        self.run(self.meta.config_set(key, value)).await
    }

    async fn close(&self) -> Result<(), Error> {
        self.run(self.meta.close()).await
    }
}

#[cfg(test)]
#[path = "tests/faulty_meta.rs"]
mod tests;
