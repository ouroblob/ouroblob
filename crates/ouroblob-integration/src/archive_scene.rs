use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::time::sleep;
use compio_sim::machine::Machine;
use compio_sim::process::Builder;
use futures_util::future::pending;
use ouroblob::objects::BucketOptions;
use ouroblob::objects::ReaderOptions;
use ouroblob_catalog::ArchivePlace;
use ouroblob_catalog::ArchiveRecord;
use ouroblob_catalog::Archives;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Contents;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::Read;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_test_bucket::TestBucket;
use ouroblob_types::Disk;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Stopwatch;

use crate::BUCKET;
use crate::ObjectScene;

const PORT: u16 = 9000;
const PREFIX: &str = "cold/";

/// An archive on a machine of its own.
pub struct ArchiveScene {
    /// The server that has it.
    pub server: TestBucket,
    /// The machine of the server.
    pub machine: Machine,
    /// How a client reaches it.
    pub options: BucketOptions,
    /// What the catalog knows of it.
    pub record: ArchiveRecord,
    shelf: Shelf,
}

impl ArchiveScene {
    /// Starts it, and registers it in the catalog.
    pub async fn start(scene: &ObjectScene) -> Self {
        let started = Rc::<RefCell<Option<TestBucket>>>::default();
        let shared = started.clone();
        let process = Builder::new("archive").spawn(move || {
            let shared = shared.clone();
            async move {
                let address = SocketAddr::new([0, 0, 0, 0].into(), PORT);
                shared.replace(Some(TestBucket::start(address).await.expect("starts")));
                pending::<()>().await;
            }
        });
        let server = loop {
            if let Some(server) = started.take() {
                break server;
            }
            sleep(Duration::from_millis(10)).await;
        };
        let endpoint = format!("http://{}:{PORT}", process.machine().ip());
        let mut options = BucketOptions::new(&endpoint, "archive", "key", "secret");
        options.patience = Duration::from_secs(5);
        let place = ArchivePlace { endpoint, bucket: "archive".to_owned(), prefix: PREFIX.to_owned() };
        let catalog = MemoryCatalog::new(scene.store.connect());
        let record = catalog.archive_register(&place).await.expect("the store works");
        // Its volumes have the same bytes as those of a disk
        let options_of_shelf =
            ShelfOptions { id: record.shelf, uuid: record.uuid, disk: Disk::Hdd, create: true };
        let shelf = Shelf::open("/archive", options_of_shelf).await.expect("creates it");
        Self { server, machine: process.machine(), options, record, shelf }
    }

    /// Lets the client of the scene read from it.
    pub async fn connect(&self, scene: &mut ObjectScene) {
        let client = scene.client.clone().with_archive(self.options.clone(), PREFIX).await;
        scene.client = client.expect("the options are right");
    }

    /// Moves all objects into a new volume here, whatever they were in, and returns the name
    /// of its object.
    pub async fn move_all(&self, scene: &ObjectScene) -> String {
        let catalog = MemoryCatalog::new(scene.store.connect());
        let bucket = catalog.bucket_get(BUCKET, Read::Fresh).await.expect("the store works");
        let bucket = bucket.expect("it is there").id;
        let mut lists: Vec<(ChunkOwner, Vec<Chunk>, Bytes)> = Vec::new();
        let names: Vec<_> = scene.written.borrow().keys().cloned().collect();
        for name in &names {
            let object = catalog.object_get(BUCKET, name, Read::Fresh).await.expect("the store works");
            let mut reader =
                scene.client.object_reader(BUCKET, name, ReaderOptions::default()).await.expect("opens it");
            let mut data = Vec::new();
            while let Some(piece) = reader.read().await.expect("reads it") {
                data.extend_from_slice(&piece);
            }
            let mut data = Bytes::from(data);
            match object.expect("it is there").contents {
                Contents::Chunks(chunks) => {
                    lists.push((ChunkOwner::object(bucket, name).expect("a name"), chunks, data));
                }
                Contents::Parts { upload, parts } => {
                    for part in parts {
                        let found = catalog.part_get(upload, &part, Read::Fresh).await;
                        let chunks = found.expect("the store works").expect("it is there").part.chunks;
                        let owner = ChunkOwner::part(upload, part.number).expect("a number");
                        lists.push((owner, chunks, data.split_to(part.size as usize)));
                    }
                }
            }
        }

        let volume = self.shelf.volume_create().await.expect("creates it");
        let id = volume.id();
        let mut moves = Vec::new();
        for (owner, chunks, mut data) in lists {
            for chunk in chunks {
                let data = data.split_to(chunk.length as usize);
                let bytes = Bytes::copy_from_slice(owner.as_str().as_bytes());
                let place = volume.write(bytes, data, chunk.crc32c).await.expect("writes it");
                moves.push((owner.clone(), chunk.offsets, place));
            }
        }
        volume.close().await.expect("closes it");
        let raw = self.shelf.volume_open_raw(id).await.expect("opens it");
        let bytes = raw.read(0..raw.len()).await.expect("reads it");
        let name = format!("{PREFIX}{}/{:020}", self.record.uuid, id.get());
        self.server.set(&name, Some(bytes));
        for (owner, old, place) in moves {
            assert!(
                catalog
                    .chunk_replace(&owner, &old, &[place], Stopwatch::start(), MAX_WRITE_TIME)
                    .await
                    .expect("the store works")
            );
        }
        name
    }
}
