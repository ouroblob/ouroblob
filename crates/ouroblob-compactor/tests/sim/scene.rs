use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use compio::runtime::JoinHandle;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::select;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::VolumeKey;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_types::Disk;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;

use crate::client::BUCKET;
use crate::client::Client;
use crate::node::Node;
use crate::nodes::RemoteNodes;

pub const SECOND: Duration = Duration::from_secs(1);

pub type SimCompactor = Compactor<MemoryCatalog, MemoryMeta, RemoteNodes>;

/// Some nodes, a store, and the objects that must be there.
#[derive(Debug)]
pub struct Scene {
    pub store: MemoryStore,
    pub client: Client,
    /// The etags of the objects, or nothing for one that is deleted or that nobody
    /// knows about, and a number that changes with each write.
    expected: RefCell<BTreeMap<String, (u64, Option<String>)>>,
    writes: Cell<u64>,
}

/// Times that are so short that everything happens many times.
pub fn options() -> CompactorOptions {
    CompactorOptions {
        interval: 5 * SECOND,
        min_age: 60 * SECOND,
        max_write_time: 30 * SECOND,
        delete_delay: 20 * SECOND,
        group_volume: 64 << 10,
        look_again: 30 * SECOND,
        repair_interval: 30 * SECOND,
        repair_after: 30 * SECOND,
        settle_time: 10 * SECOND,
        ..CompactorOptions::default()
    }
}

impl Scene {
    pub async fn new(nodes: u64) -> Rc<Self> {
        Self::in_zones(&vec![""; nodes as usize]).await
    }

    /// Starts a node in each of these zones, of which some can be the same.
    pub async fn in_zones(zones: &[&str]) -> Rc<Self> {
        Self::start(zones, 1 << 40, None).await
    }

    /// Starts nodes whose disks have so many bytes, as far as anybody knows.
    pub async fn with_disks(nodes: u64, size: u64) -> Rc<Self> {
        Self::start(&vec![""; nodes as usize], size, None).await
    }

    /// Like [`Self::with_disks`], but the last one is a second disk of the node before it, which
    /// that never writes to.
    pub async fn with_a_second_disk(disks: u64, size: u64, disk: Disk) -> Rc<Self> {
        Self::start(&vec![""; disks as usize], size, Some(disk)).await
    }

    async fn start(zones: &[&str], size: u64, second: Option<Disk>) -> Rc<Self> {
        let store = MemoryStore::new();
        let nodes: Vec<_> = (1..=zones.len() as u64).map(|id| Node::new(id, &store)).collect();
        if let [.., owner, last] = &nodes[..]
            && let Some(disk) = second
        {
            last.owner.set(owner.id);
            last.is_hdd.set(disk == Disk::Hdd);
            last.is_avoided.set(true);
        }
        for (node, zone) in nodes.iter().zip(zones) {
            node.zone.replace((*zone).to_owned());
            node.size.set(size);
            node.start().await;
        }
        let catalog = MemoryCatalog::new(store.connect());
        catalog.bucket_create(BUCKET).await.expect("creates it");
        let client = Client {
            catalog,
            nodes: RemoteNodes {
                nodes: Rc::new(nodes),
                faults: Rc::default(),
                after: Default::default(),
                is_compactor: false,
                moved: Rc::default(),
            },
            is_lazy: Rc::default(),
            archive: Rc::default(),
        };
        Rc::new(Self { store, client, expected: RefCell::default(), writes: Cell::default() })
    }

    pub fn nodes(&self) -> &[Node] {
        &self.client.nodes.nodes
    }

    /// Makes a compactor in a process of its own, whose calls to nodes can fail.
    pub fn compactor(&self, options: CompactorOptions, faults: f64) -> (MemoryMeta, SimCompactor) {
        let nodes = RemoteNodes { faults: Rc::new(Cell::new(faults)), ..self.client.nodes.clone() };
        self.compactor_with(options, nodes)
    }

    /// Makes a compactor that reaches the nodes in this way.
    pub fn compactor_with(
        &self,
        options: CompactorOptions,
        nodes: RemoteNodes,
    ) -> (MemoryMeta, SimCompactor) {
        let nodes = RemoteNodes { is_compactor: true, ..nodes };
        let meta = self.store.connect();
        (
            meta.clone(),
            Compactor::new(MemoryCatalog::new(meta.clone()), meta, nodes, options)
                .expect("the times are right"),
        )
    }

    /// Runs compactors one after the other, each of which is killed at any moment, and
    /// can't reach the store at times.
    pub fn spawn_compactors(self: &Rc<Self>, options: CompactorOptions, faults: f64) -> JoinHandle<()> {
        let scene = self.clone();
        spawn(async move {
            loop {
                let (session, compactor) = scene.compactor(options, faults);
                let life = SECOND.mul_f64(compio_sim::rand::f64() * if chance(0.5) { 20.0 } else { 200.0 });
                let trouble = async {
                    loop {
                        sleep(SECOND * below(60) as u32).await;
                        session.set_away(true);
                        sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
                        session.set_away(false);
                    }
                };
                let work = async { _ = select(pin!(compactor.run()), pin!(trouble)).await };
                let _ = compio::time::timeout(life, work).await;
                sleep(SECOND * below(5) as u32).await;
                session.end_session();
            }
        })
    }

    pub fn set(&self, name: &str, etag: Option<String>) {
        self.writes.set(self.writes.get() + 1);
        self.expected.borrow_mut().insert(name.to_owned(), (self.writes.get(), etag));
    }

    fn expected(&self, name: &str) -> (u64, Option<String>) {
        self.expected.borrow().get(name).cloned().unwrap_or_default()
    }

    pub async fn put(&self, name: &str, slow: Duration) {
        let etag = self.client.object_put(name, slow).await;
        self.set(name, etag.ok());
    }

    /// Writes an object in parts, until one is completed.
    pub async fn upload(&self, name: &str) {
        loop {
            if let Some(etag) = self.client.object_upload(name, Duration::ZERO).await.expect("works") {
                return self.set(name, Some(etag));
            }
        }
    }

    pub async fn delete(&self, name: &str) {
        self.set(name, None);
        self.client.catalog.object_delete(BUCKET, name, None).await.expect("the store works");
    }

    /// Aborts all uploads that nobody has completed.
    pub async fn abort_uploads(&self) {
        let catalog = &self.client.catalog;
        for upload in catalog.upload_list(BUCKET, "", None, 1000).await.expect("the store works") {
            catalog.upload_abort(BUCKET, &upload.name, upload.id).await.expect("nobody completes it");
        }
    }

    /// Writes, replaces and deletes one object again and again.
    pub async fn write(&self, name: &str, times: u32) {
        for _ in 0..times {
            // Shorter than the time after which unused chunks are deleted
            let slow = 25 * SECOND;
            match below(10) {
                0..5 => self.put(name, slow).await,
                5..8 => {
                    let before = self.expected(name);
                    // Each part takes that long
                    match self.client.object_upload(name, slow).await {
                        Ok(Some(etag)) => self.set(name, Some(etag)),
                        Ok(None) => assert_eq!(self.expected(name), before),
                        Err(_) => self.set(name, None),
                    }
                }
                _ => self.delete(name).await,
            }
            sleep(SECOND * below(60) as u32).await;
        }
    }

    /// Reads one object again and again, with a pause after it was looked up.
    pub async fn read(&self, name: &str) {
        loop {
            sleep(SECOND.mul_f64(compio_sim::rand::f64() * 5.0)).await;
            self.read_once(name, 10 * SECOND).await;
        }
    }

    /// Reads an object that must be there, with a pause of up to that long after it was
    /// looked up. If the only good copy is on a node that is down, it waits for a while.
    pub async fn read_once(&self, name: &str, pause: Duration) {
        let mut tries = 0;
        loop {
            let before = self.expected(name);
            let Some(object) = self.client.object_get(name).await else {
                assert!(before.1.is_none() || self.expected(name) != before, "{name} is lost");
                return;
            };
            let Some(chunks) = self.client.chunks(name, &object).await else {
                assert!(self.expected(name) != before, "the parts of {name} are lost");
                return;
            };
            // The compactor may move them now, but the old copies stay for a while
            sleep(pause.mul_f64(compio_sim::rand::f64())).await;
            let Err(error) = self.client.chunks_check(&chunks, &object.etag).await else { return };
            tries += 1;
            assert!(tries < 100 && error.contains("is down"), "{name}: {error}");
            sleep(SECOND).await;
        }
    }

    /// Returns the chunks of an object that is there, with their owners.
    pub async fn chunks(&self, name: &str) -> Vec<(ChunkOwner, Chunk)> {
        let object = self.client.object_get(name).await.expect("it is there");
        self.client.chunks(name, &object).await.expect("nobody deletes it")
    }

    /// Returns the volumes of a shelf that any record lists.
    pub async fn listed_on(&self, shelf: ShelfId) -> Vec<VolumeKey> {
        let catalog = &self.client.catalog;
        let mut listed = BTreeSet::new();
        let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("works").expect("it is there");
        let objects = catalog.object_walk(bucket.id, None, 1000).await.expect("works").found;
        let parts = catalog.part_chunks(None, 1000).await.expect("works");
        let chunks = objects.into_iter().filter_map(|(_, object)| match object.contents {
            Contents::Chunks(chunks) => Some(chunks),
            Contents::Parts { .. } => None,
        });
        for chunk in chunks.chain(parts.into_iter().map(|(.., chunks)| chunks)).flatten() {
            listed.extend(chunk.offsets.into_iter().map(VolumeKey::from));
        }
        for group in catalog.group_walk(None, 1000).await.expect("works").found {
            listed.extend(group.volumes().map(|v| VolumeKey { shelf: v.shelf, volume: v.volume }));
        }
        listed.into_iter().filter(|volume| volume.shelf == shelf).collect()
    }

    pub async fn is_grouped(&self, offset: Offset) -> bool {
        let group = self.client.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await;
        group.expect("the store works").is_some()
    }

    /// Checks that everything is there that should be, on `replicas` nodes each or in a
    /// group, and returns where.
    pub async fn check(&self, replicas: usize) -> Vec<Offset> {
        let names: Vec<_> = self.expected.borrow().keys().cloned().collect();
        let mut offsets = Vec::new();
        for name in names {
            self.read_once(&name, Duration::ZERO).await;
            let Some(object) = self.client.object_get(&name).await else { continue };
            if let (_, Some(etag)) = self.expected(&name) {
                assert_eq!(object.etag, etag, "{name} is an old one");
            }
            for (owner, chunk) in self.client.chunks(&name, &object).await.expect("nobody deletes it") {
                if self.client.archived_name(chunk.offsets[0]).await.is_some() {
                    continue;
                }
                let count = if self.is_grouped(chunk.offsets[0]).await { 1 } else { replicas };
                assert_eq!(chunk.offsets.len(), count, "{owner}: {:?}", chunk.offsets);
                for offset in &chunk.offsets {
                    let read =
                        ouroblob_compactor::Nodes::chunk_read(&self.client.nodes, *offset, chunk.crc32c)
                            .await;
                    assert_eq!(read.expect("the copy is there").len() as u64, chunk.length);
                }
                offsets.extend(chunk.offsets);
            }
        }
        offsets
    }
}

/// Runs a test that takes longer than an hour of the simulated clock.
pub fn long<F: Future<Output = ()> + 'static>(name: &str, test: fn() -> F) {
    let config = compio_sim::runner::Config::from_env().configure(|builder| {
        builder.time_limit(None);
    });
    config.run(name, test);
}
