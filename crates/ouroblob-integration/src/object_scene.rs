use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob::objects::ByteRange;
use ouroblob::objects::CatalogError;
use ouroblob::objects::Client;
use ouroblob::objects::Error;
use ouroblob::objects::Object;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;

use crate::Content;
use crate::StorageNode;
use crate::trust;

/// Where all objects are.
pub const BUCKET: &str = "bucket";

/// Some nodes with a client that stores objects on them, and what it was told about
/// each.
#[derive(Debug)]
pub struct ObjectScene {
    /// The state of the cluster.
    pub store: MemoryStore,
    /// The nodes.
    pub nodes: Vec<StorageNode>,
    /// The client.
    pub client: Client<MemoryCatalog, MemoryMeta>,
    /// Those that must be there.
    pub written: RefCell<BTreeMap<String, Content>>,
    /// Those that must not be there.
    pub missing: RefCell<BTreeSet<String>>,
    last: RefCell<u64>,
}

impl ObjectScene {
    /// Starts so many nodes, and creates a bucket with this number of replicas.
    /// The nodes sync each chunk.
    pub async fn start(nodes: u64, replicas: u32) -> Self {
        Self::start_with(nodes, replicas, true).await
    }

    /// Like [`start`](Self::start), but says whether the nodes sync each chunk.
    pub async fn start_with(nodes: u64, replicas: u32, sync: bool) -> Self {
        let store = MemoryStore::new();
        let nodes: Vec<_> =
            (1..=nodes).map(|id| StorageNode::start(&store, id, ["a", "b"][id as usize % 2], sync)).collect();
        let meta = store.connect();
        let replicas = NonZeroU32::new(replicas).expect("at least one");
        meta.config_set(BUCKET_REPLICAS, replicas).await.expect("the store works");
        let client = Client::new(MemoryCatalog::new(meta.clone()), meta, "a").with_trust(trust());
        let (written, missing, last) = Default::default();
        let scene = Self { store, nodes, client, written, missing, last };
        scene.until_ready().await;
        scene.client.bucket_create(BUCKET).await.expect("the store works");
        scene
    }

    /// Waits until all nodes work.
    pub async fn until_ready(&self) {
        while !self.nodes.iter().all(StorageNode::is_ready) {
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Writes an object at once or in parts, or stops halfway. Notes what must be there
    /// now.
    ///
    /// # Errors
    ///
    /// When it isn't stored.
    pub async fn write(&self, content: Content) -> Result<(), Error> {
        self.last.replace_with(|last| *last + 1);
        let name = format!("object{}", self.last.borrow());
        // Until the client says that it is there, or that it doesn't know
        self.missing.borrow_mut().insert(name.clone());
        let closed = if chance(0.2) {
            self.write_parts(&name, content).await?
        } else {
            let mut writer = self.client.object_writer(BUCKET, &name, WriterOptions::default()).await?;
            for piece in content.pieces(0..content.size) {
                writer.write(piece).await?;
            }
            self.close(&name, async || writer.close("etag", None).await).await?
        };
        if let Some(object) = closed {
            assert_eq!((object.size, object.etag.as_str()), (content.size, "etag"));
            self.written.borrow_mut().insert(name, content);
        }
        Ok(())
    }

    async fn write_parts(&self, name: &str, content: Content) -> Result<Option<Object>, Error> {
        let upload = self.client.upload_create(BUCKET, name, UploadOptions::default()).await?;
        let middle = below(content.size + 1);
        let mut parts = Vec::new();
        for (number, range) in [(1, 0..middle), (7, middle..content.size)] {
            let mut writer = self.client.upload_writer(&upload, number).await?;
            for piece in content.pieces(range) {
                writer.write(piece).await?;
            }
            parts.push((number, writer.close(format!("part{number}"), None).await?.etag));
        }
        self.close(name, async || self.client.upload_complete(&upload, &parts, "etag", None, None).await)
            .await
    }

    /// Makes an object exist, or sometimes not. Notes if nobody knows whether it does.
    async fn close(
        &self,
        name: &str,
        close: impl AsyncFnOnce() -> Result<Object, Error>,
    ) -> Result<Option<Object>, Error> {
        if chance(0.1) {
            return Ok(None);
        }
        self.missing.borrow_mut().remove(name);
        let result = close().await;
        if let Err(error) = &result
            && !matches!(error, Error::Catalog(CatalogError::Meta(_) | CatalogError::Busy))
        {
            self.missing.borrow_mut().insert(name.to_owned());
        }
        result.map(Some)
    }

    /// Reads an object that must be there, or a range of it, and checks what it gets.
    ///
    /// # Errors
    ///
    /// When it can't be read.
    pub async fn read(&self, name: &str) -> Result<(), Error> {
        let content = self.written.borrow()[name];
        let (mut options, mut range) = (ReaderOptions::default(), 0..content.size);
        if content.size > 0 && chance(0.5) {
            let start = below(content.size);
            range = start..start + 1 + below(content.size - start);
            options.range = Some(ByteRange::Within(range.clone()));
        }
        let reader = self.client.object_reader(BUCKET, name, options).await?;
        content.check(reader, range).await
    }

    /// Reads any object that must be there, if there is one.
    ///
    /// # Errors
    ///
    /// When it can't be read.
    pub async fn read_any(&self) -> Result<(), Error> {
        let names: Vec<_> = self.written.borrow().keys().cloned().collect();
        match compio_sim::rand::choose(&names) {
            Some(name) => self.read(name).await,
            None => Ok(()),
        }
    }

    /// Reads all objects that must be there, and checks that the others are not.
    ///
    /// # Panics
    ///
    /// When that isn't so.
    pub async fn check(&self) {
        let names: Vec<_> = self.written.borrow().keys().cloned().collect();
        for name in names {
            self.read(&name).await.unwrap_or_else(|error| panic!("{name}: {error:?}"));
        }
        let list = self.client.object_list(BUCKET, "", "", "", usize::MAX).await.expect("the store works");
        for (name, _) in list.objects {
            assert!(!self.missing.borrow().contains(&name), "{name} was never closed");
        }
    }
}
