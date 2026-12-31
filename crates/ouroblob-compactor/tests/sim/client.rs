use std::cell::Cell;
use std::cell::RefCell;
use std::ops::Range;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::range;
use compio_sim::rand::shuffle;
use ouroblob_catalog::Archives;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::ChunkOwner;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::GroupRecord;
use ouroblob_catalog::Groups;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::NewPart;
use ouroblob_catalog::NewUpload;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::Read;
use ouroblob_compactor::Error;
use ouroblob_compactor::Nodes;
use ouroblob_compactor::VolumeKey;
use ouroblob_group::Scheme;
use ouroblob_group::VolumeSource;
use ouroblob_group::restore;
use ouroblob_shelf::VolumeParser;
use ouroblob_test_bucket::TestBucket;
use ouroblob_types::MAX_WRITE_TIME;
use ouroblob_types::Offset;
use ouroblob_types::Stopwatch;

use crate::node::Node;
use crate::nodes::RemoteNodes;

pub const BUCKET: &str = "photos";
pub const REPLICAS: usize = 3;

/// Reads and writes objects, as users do.
#[derive(Clone, Debug)]
pub struct Client {
    pub catalog: MemoryCatalog,
    pub nodes: RemoteNodes,
    /// Whether it says that an object is there once two copies are, and adds the last one
    /// later.
    pub is_lazy: Rc<Cell<bool>>,
    /// The server of the archive, if there is one.
    pub archive: Rc<RefCell<Option<TestBucket>>>,
}

struct GroupVolumes<'a> {
    nodes: &'a RemoteNodes,
    group: &'a GroupRecord,
}

impl VolumeSource for GroupVolumes<'_> {
    type Error = Error;

    async fn read(&self, volume: usize, range: Range<u64>) -> Result<Bytes, Error> {
        let volume = self.group.volumes().nth(volume).expect("there are so many");
        self.nodes.volume_read(VolumeKey { shelf: volume.shelf, volume: volume.volume }, range).await
    }
}

/// Why an object couldn't be written. Nobody was told that it is there.
#[derive(Debug)]
pub struct NotWritten;

/// The etag says what the content must be.
fn etag(data: &[u8]) -> String {
    format!("{:08x}", crc32c::crc32c(data))
}

impl Client {
    /// Writes chunks to three nodes each, in as many zones as possible, or two if it is lazy or there are no more. All together
    /// take up to `slow`.
    pub async fn chunks_write(
        &self,
        owner: &ChunkOwner,
        slow: Duration,
    ) -> Result<(Vec<Chunk>, Vec<u8>), NotWritten> {
        let copies = if self.is_lazy.get() { REPLICAS - 1 } else { REPLICAS };
        let (mut chunks, mut all) = (Vec::new(), Vec::new());
        let count = range(1..4);
        for _ in 0..count {
            let data = Bytes::from(vec![below(256) as u8; range(1..20_000) as usize]);
            let mut nodes: Vec<_> = self.nodes.nodes.iter().collect();
            nodes.dedup_by_key(|node| node.owner.get());
            shuffle(&mut nodes);
            let mut zones = Vec::new();
            let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
            let mut offsets = Vec::new();
            while !nodes.is_empty() && offsets.len() < copies {
                let in_zone = |node: &Node| zones.iter().filter(|zone| **zone == *node.zone.borrow()).count();
                let best = (0..nodes.len()).min_by_key(|index| in_zone(nodes[*index]));
                let node = nodes.remove(best.expect("there are some"));
                let written =
                    self.nodes.chunk_write(node.owner.get(), owner.clone(), data.clone(), false).await;
                if let Ok(offset) = written {
                    offsets.push(offset);
                    zones.push(node.zone.borrow().clone());
                }
            }
            if offsets.len() < REPLICAS / 2 + 1 {
                return Err(NotWritten);
            }
            chunks.push(Chunk { length: data.len() as u64, crc32c: crc32c::crc32c(&data), offsets });
            all.extend_from_slice(&data);
            sleep(slow.mul_f64(compio_sim::rand::f64() / count as f64)).await;
        }
        Ok((chunks, all))
    }

    /// Adds the last copy of each chunk, a while after the others were confirmed. It is there
    /// or not in the end.
    fn copies_add(&self, owner: ChunkOwner, chunks: Vec<Chunk>, data: Vec<u8>) {
        if !self.is_lazy.get() {
            return;
        }
        let (client, started) = (self.clone(), Stopwatch::start());
        let add = async move {
            let mut data = Bytes::from(data);
            for chunk in chunks {
                let data = data.split_to(chunk.length as usize);
                sleep(Duration::from_millis(below(3000))).await;
                let mut nodes: Vec<_> = client.nodes.nodes.iter().collect();
                shuffle(&mut nodes);
                let (others, mut nodes): (Vec<_>, Vec<_>) = nodes
                    .into_iter()
                    .partition(|node| chunk.offsets.iter().any(|at| at.shelf == node.shelf_id()));
                nodes.sort_by_key(|node| others.iter().filter(|other| other.zone == node.zone).count());
                let node = nodes.first().expect("there are more").id;
                let bytes = Bytes::copy_from_slice(owner.as_str().as_bytes());
                if let Ok(offset) = client.nodes.chunk_write(node, bytes, data, false).await {
                    let offsets = [chunk.offsets.clone(), vec![offset]].concat();
                    _ = client
                        .catalog
                        .chunk_replace(&owner, &chunk.offsets, &offsets, started, MAX_WRITE_TIME)
                        .await;
                }
            }
        };
        spawn(add).detach();
    }

    /// Returns the owner of the chunks of an object without parts.
    async fn object_owner(&self, name: &str) -> Result<ChunkOwner, NotWritten> {
        let bucket = self.catalog.bucket_get(BUCKET, Read::Cached).await.map_err(|_| NotWritten)?;
        Ok(ChunkOwner::object(bucket.ok_or(NotWritten)?.id, name).expect("the name is fine"))
    }

    /// Writes an object, and returns its etag. After an error of the store it may be
    /// there or not.
    pub async fn object_put(&self, name: &str, slow: Duration) -> Result<String, NotWritten> {
        self.object_put_after(name, slow, async {}).await
    }

    /// Like [`Self::object_put`], but does something else before the catalog knows.
    pub async fn object_put_after(
        &self,
        name: &str,
        slow: Duration,
        first: impl Future<Output = ()>,
    ) -> Result<String, NotWritten> {
        let owner = self.object_owner(name).await?;
        let (chunks, data) = self.chunks_write(&owner, slow).await?;
        first.await;
        let etag = etag(&data);
        let (size, chunks_now) = (data.len() as u64, chunks.clone());
        let object = NewObject { size, etag: etag.clone(), chunks: chunks_now, ..NewObject::default() };
        self.catalog.object_commit(BUCKET, name, object, Condition::None).await.map_err(|_| NotWritten)?;
        self.copies_add(owner, chunks, data);
        Ok(etag)
    }

    /// Writes an object whose first copy is that of another one, as on a disk that was put
    /// back to an older state and written to again. Returns its etag.
    pub async fn object_put_wrong(&self, name: &str) -> String {
        let owner = self.object_owner(name).await.expect("the store works");
        let owner = Bytes::copy_from_slice(owner.as_str().as_bytes());
        let right = Bytes::from(vec![below(255) as u8; 5000]);
        let mut nodes: Vec<_> = self.nodes.nodes.iter().map(|node| node.owner.get()).collect();
        nodes.dedup();
        shuffle(&mut nodes);
        let mut offsets = Vec::new();
        for node in &nodes[..REPLICAS] {
            let data = if offsets.is_empty() { Bytes::from(vec![255; 5000]) } else { right.clone() };
            offsets.push(self.nodes.chunk_write(*node, owner.clone(), data, false).await.expect("works"));
        }
        let (length, etag) = (right.len() as u64, etag(&right));
        let chunks = vec![Chunk { length, crc32c: crc32c::crc32c(&right), offsets }];
        let object = NewObject { size: length, etag: etag.clone(), chunks, ..NewObject::default() };
        self.catalog.object_commit(BUCKET, name, object, Condition::None).await.expect("works");
        etag
    }

    /// Writes an object in parts, some of which are written twice, and returns its etag.
    /// Nothing if it is aborted, or left alone.
    pub async fn object_upload(&self, name: &str, slow: Duration) -> Result<Option<String>, NotWritten> {
        let upload = self.catalog.upload_create(BUCKET, name, NewUpload::default()).await;
        let upload = upload.map_err(|_| NotWritten)?;
        let mut parts = Vec::<(u32, String, Vec<u8>)>::new();
        for number in [1, 2, 2, 5] {
            let owner = ChunkOwner::part(upload, number).expect("the number is fine");
            let (chunks, data) = self.chunks_write(&owner, slow).await?;
            let part = NewPart { size: data.len() as u64, etag: etag(&data), chunks, ..NewPart::default() };
            parts.retain(|(other, ..)| *other != number);
            parts.push((number, part.etag.clone(), data));
            self.catalog.part_commit(BUCKET, name, upload, number, part).await.map_err(|_| NotWritten)?;
        }
        match below(6) {
            0 => return Ok(None),
            1 => {
                self.catalog.upload_abort(BUCKET, name, upload).await.map_err(|_| NotWritten)?;
                return Ok(None);
            }
            // The last part is left out
            2 => drop(parts.pop()),
            _ => {}
        }
        let all: Vec<u8> = parts.iter().flat_map(|(.., data)| data).copied().collect();
        let parts: Vec<_> = parts.into_iter().map(|(number, etag, _)| (number, etag)).collect();
        let etag = etag(&all);
        let done = self
            .catalog
            .upload_complete(BUCKET, name, upload, &parts, etag.clone(), None, Condition::None)
            .await;
        done.map_err(|_| NotWritten)?;
        Ok(Some(etag))
    }

    pub async fn object_get(&self, name: &str) -> Option<ObjectRecord> {
        self.catalog.object_get(BUCKET, name, Read::Fresh).await.expect("the store works")
    }

    /// Returns the chunks of an object, with their owners. Nothing if it is gone.
    pub async fn chunks(&self, name: &str, object: &ObjectRecord) -> Option<Vec<(ChunkOwner, Chunk)>> {
        let (upload, parts) = match &object.contents {
            Contents::Chunks(chunks) => {
                let owner = self.object_owner(name).await.expect("the store works");
                return Some(chunks.iter().map(|chunk| (owner.clone(), chunk.clone())).collect());
            }
            Contents::Parts { upload, parts } => (*upload, parts),
        };
        let mut chunks = Vec::new();
        for part in parts {
            let owner = ChunkOwner::part(upload, part.number).expect("the number is fine");
            let found = self.catalog.part_get(upload, part, Read::Fresh).await.expect("the store works")?;
            chunks.extend(found.part.chunks.into_iter().map(|chunk| (owner.clone(), chunk)));
        }
        Some(chunks)
    }

    /// Checks that chunks have what the etag says, from copies on nodes that run.
    pub async fn chunks_check(&self, chunks: &[(ChunkOwner, Chunk)], expected: &str) -> Result<(), String> {
        let mut all = Vec::new();
        for (owner, chunk) in chunks {
            all.extend_from_slice(&self.chunk_read(owner, chunk).await?);
        }
        let found = etag(&all);
        if found == expected { Ok(()) } else { Err(format!("the etag is {found}, not {expected}")) }
    }

    /// Reads a chunk from the other volumes of its group.
    async fn chunk_restore(&self, offset: Offset) -> Result<Bytes, String> {
        let group = self.catalog.group_find(offset.shelf, offset.volume, Read::Fresh).await;
        let group = group.expect("the store works").ok_or("it is in no group")?;
        let number = group.number_of(offset.shelf, offset.volume).expect("it was found by it");
        let source = GroupVolumes { nodes: &self.nodes, group: &group };
        let scheme = Scheme::new(group.data.len(), group.parity.len()).expect("it was made with it");
        let length = group.data[number].length;
        let volume = restore(&source, scheme, number, 0..length).await.map_err(|error| error.to_string())?;
        let mut parser = VolumeParser::new(offset.shelf, offset.volume, length);
        parser.push(&volume);
        while let Some(chunk) = parser.next_chunk().map_err(|error| error.to_string())? {
            if chunk.offset == offset {
                return Ok(chunk.data.expect("it always comes with it"));
            }
        }
        Err("it isn't in the volume".to_owned())
    }

    /// Returns the name of the object that has the volume of a place in an archive, or nothing
    /// if the place is on a node.
    pub async fn archived_name(&self, offset: Offset) -> Option<String> {
        let archive = self.catalog.archive_find(offset.shelf, Read::Fresh).await.expect("the store works")?;
        Some(format!("{}{}/{:020}", archive.place.prefix, archive.uuid, offset.volume.get()))
    }

    async fn chunk_read(&self, owner: &ChunkOwner, chunk: &Chunk) -> Result<Bytes, String> {
        if let Some(name) = self.archived_name(chunk.offsets[0]).await {
            assert_eq!(chunk.offsets.len(), 1, "it is there and elsewhere");
            let volume = self.archive.borrow().as_ref().expect("there is one").get(&name);
            let volume = volume.ok_or_else(|| format!("the archive has no {name}"))?;
            let bytes = volume.slice(chunk.offsets[0].position as usize..);
            let found = ouroblob_shelf::Chunk::parse(chunk.offsets[0], &bytes).map_err(|e| e.to_string())?;
            assert_eq!((found.len, found.crc), (chunk.length, chunk.crc32c), "another chunk is there");
            return Ok(found.data.expect("it always comes with it"));
        }
        let mut errors = Vec::new();
        for offset in &chunk.offsets {
            match self.nodes.chunk_read(*offset, chunk.crc32c).await {
                Ok(data) => return Ok(data),
                Err(error) => errors.push(error.to_string()),
            }
        }
        for offset in &chunk.offsets {
            match self.chunk_restore(*offset).await {
                Ok(data) => return Ok(data),
                Err(error) => errors.push(error),
            }
        }
        Err(format!("no copy of {owner} at {:?} can be read: {errors:?}", chunk.offsets))
    }
}
