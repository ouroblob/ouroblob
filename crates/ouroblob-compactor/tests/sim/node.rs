use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use compio::buf::BufResult;
use compio::io::AsyncReadAtExt;
use compio::io::AsyncWriteAtExt;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::lock::Mutex;
use ouroblob_compactor::Error;
use ouroblob_compactor::VolumeInfo;
use ouroblob_compactor::VolumeKey;
use ouroblob_compactor::VolumeKind;
use ouroblob_meta::DiskStats;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_meta::NewShelf;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::NodeStats;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStats;
use ouroblob_meta::ShelfStatus;
use ouroblob_shelf::Shelf;
use ouroblob_shelf::ShelfOptions;
use ouroblob_shelf::Volume;
use ouroblob_shelf::VolumeBuilder;
use ouroblob_shelf::VolumeParser;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

/// The size at which a volume is closed.
const FULL: u64 = 64 << 10;
/// The disk loses pages as a whole.
const PAGE: usize = 4096;
/// After how long the system has put on disk what was written.
pub const FLUSH: Duration = Duration::from_secs(5);

/// When a simulation starts, in milliseconds since 1970.
const START_MS: u64 = 1_735_689_600_000;

/// A node with one shelf, which has the same number.
#[derive(Debug)]
pub struct Node {
    pub id: NodeId,
    /// The node that has the shelf, if that is another one of these. Then this is one more disk.
    pub owner: Cell<NodeId>,
    store: MemoryStore,
    running: RefCell<Option<Rc<Running>>>,
    /// The connection to the store of the last process.
    session: RefCell<Option<MemoryMeta>>,
    /// The volume that the last process has left open.
    left_open: Cell<Option<VolumeId>>,
    pub free_bytes: Cell<u64>,
    /// Whether it tells the cluster that it is a hard disk.
    pub is_hdd: Cell<bool>,
    /// Whether its node writes only to its other disks.
    pub is_avoided: Cell<bool>,
    /// The size of the disk that it tells the cluster.
    pub size: Cell<u64>,
    /// What else it tells about the disk, if that isn't full.
    pub status: Cell<ShelfStatus>,
    /// How many bytes its volumes can take, if that is limited.
    pub capacity: Cell<Option<u64>>,
    /// How many of these users leave to what frees space.
    pub reserve: Cell<u64>,
    /// How it treats a compactor.
    pub sick: Cell<Sick>,
    /// What was written to the open volume and nobody has put on disk: when, and up to where.
    unsynced: RefCell<Vec<(Instant, u64)>>,
    /// Where that begins.
    synced: Cell<u64>,
    /// How far its clock is off.
    pub clock_off_ms: Cell<i64>,
    /// Whether it knows that its shelf should become empty.
    pub is_closed: Cell<bool>,
    /// Where it says that it is from its next start on.
    pub zone: RefCell<String>,
}

/// What doesn't work on a node that is there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Sick {
    #[default]
    Nothing,
    /// It never answers.
    Hangs,
    FailsWrites,
    /// It can't tell yet what is on its shelf.
    HasJustStarted,
}

#[derive(Debug)]
pub struct Running {
    pub shelf: Shelf,
    open: Mutex<Option<Volume>>,
}

impl Node {
    /// Makes a node that doesn't run yet.
    pub fn new(id: u64, store: &MemoryStore) -> Self {
        let (running, session, left_open) = Default::default();
        let (free_bytes, sick) = (Cell::new(1 << 40), Cell::default());
        let (unsynced, synced, is_closed, zone, clock_off_ms, capacity) = Default::default();
        let store = store.clone();
        let id = NodeId::new(id);
        let owner = Cell::new(id);
        Self {
            id,
            owner,
            store,
            running,
            session,
            left_open,
            free_bytes,
            is_hdd: Cell::default(),
            is_avoided: Cell::default(),
            size: Cell::default(),
            status: Cell::new(ShelfStatus::Online),
            capacity,
            reserve: Cell::default(),
            sick,
            unsynced,
            synced,
            clock_off_ms,
            is_closed,
            zone,
        }
    }

    /// What its clock says.
    pub fn clock_ms(&self) -> u64 {
        self.store.time_ms().saturating_add_signed(self.clock_off_ms.get())
    }

    pub fn shelf_id(&self) -> ShelfId {
        ShelfId::new(self.id.get())
    }

    fn dir(&self) -> String {
        format!("/node{}", self.id)
    }

    /// Starts the next process, once the store has forgotten the last one.
    pub async fn start(&self) {
        self.end_session();
        let (id, uuid) = (self.shelf_id(), Uuid::from_u128(self.id.get().into()));
        let options = ShelfOptions { id, uuid, disk: Disk::Ssd, create: true };
        let shelf = Shelf::open(self.dir(), options).await.expect("opens it");
        let session = self.store.connect();
        let new = NewShelf {
            uuid,
            disk: if self.is_hdd.get() { Disk::Hdd } else { Disk::Ssd },
            zone: self.zone.borrow().clone(),
            capacity_bytes: self.size.get(),
            filesystem: String::new(),
            device: String::new(),
            serial: String::new(),
        };
        let record = session.shelf_register(new).await.expect("the store works");
        assert_eq!(record.id, id, "they are started in the order of their ids");
        if record.state == ShelfState::Registered {
            session.shelf_set_state(uuid, record.state, ShelfState::Active).await.expect("it is new");
        }
        self.is_closed.set(matches!(record.state, ShelfState::Draining | ShelfState::Drained));
        let (data_address, replica_address) = (self.id.to_string(), self.id.to_string());
        let zone = self.zone.borrow().clone();
        let record = NodeRecord { data_address, replica_address, zone, ..NodeRecord::default() };
        if self.owner.get() == self.id {
            session.node_claim(self.id, record).await.expect("is free");
        }
        session.shelf_claim(id, self.owner.get()).await.expect("is free");
        self.session.replace(Some(session));
        self.report().await;
        self.running.replace(Some(Rc::new(Running { shelf, open: Mutex::default() })));
    }

    /// Tells the store how much room there is.
    pub async fn report(&self) {
        let mut free_bytes = self.free_bytes.get();
        let mut is_open = !self.is_closed.get();
        if self.capacity.get().is_some() {
            is_open &= self.check_room(false).await.is_ok();
            // A compactor leaves so much alone
            free_bytes = (1 << 30) + self.room().await;
        }
        let writable = u32::from(is_open);
        let ssd = DiskStats { shelves: 1, writable, total_bytes: 1 << 40, free_bytes };
        let session = self.session.borrow().clone();
        if let Some(session) = session {
            let is_full = self.check_room(false).await.is_err();
            let status = if is_full { ShelfStatus::Full } else { self.status.get() };
            let stats = ShelfStats { status, total_bytes: self.size.get(), free_bytes, volumes: 0 };
            // The claims may have been given up meanwhile
            let _ = session.shelf_report(self.shelf_id(), stats).await;
            if self.owner.get() == self.id {
                let stats = NodeStats { ssd, ..NodeStats::default() };
                let _ = session.node_report(self.id, stats).await;
            }
        }
    }

    /// Returns how much the volumes can still take.
    async fn room(&self) -> u64 {
        let Some(capacity) = self.capacity.get() else { return u64::MAX };
        let volumes = self.volumes().await.unwrap_or_default();
        capacity.saturating_sub(volumes.iter().map(|volume| volume.length).sum())
    }

    /// Fails if the disk is full. Users leave a part of it to what frees space.
    pub async fn check_room(&self, frees_space: bool) -> Result<(), Error> {
        let reserve = if frees_space { 0 } else { self.reserve.get() };
        if self.room().await > reserve + FULL {
            return Ok(());
        }
        Err(Error::Node(format!("the disk of node {} is full", self.id)))
    }

    pub async fn state(&self) -> ShelfState {
        let uuid = Uuid::from_u128(self.id.get().into());
        self.store.connect().shelf_find(uuid).await.expect("the store works").expect("it was started").state
    }

    /// Changes the state of the shelf, and doesn't tell the node.
    pub async fn set_state(&self, to: ShelfState) {
        let uuid = Uuid::from_u128(self.id.get().into());
        // A compactor may change it at the same time
        while self.store.connect().shelf_set_state(uuid, self.state().await, to).await.is_err() {}
    }

    /// Changes the state of the shelf. The node finds out about it a while later, if it runs.
    pub async fn change_state(&self, to: ShelfState) {
        self.set_state(to).await;
        sleep(Duration::from_millis(below(5000))).await;
        self.is_closed.set(to != ShelfState::Active);
        self.report().await;
        if to != ShelfState::Active {
            self.close().await;
        }
    }

    /// Returns the shelf, if it gets new data.
    pub fn open_shelf(&self) -> Result<Rc<Running>, Error> {
        if self.is_closed.get() {
            return Err(Error::Node(format!("node {} has no shelf for that", self.id)));
        }
        self.running()
    }

    /// Ends the process, which leaves its volume open, and its claims.
    pub fn kill(&self) {
        if let Some(running) = self.running.take() {
            // Unless it is just about to be written to
            let open = running.open.try_lock();
            self.left_open.set(open.and_then(|open| Some(open.as_ref()?.id())));
        }
    }

    /// Ends the process as a power cut does: any pages can be lost that were written less than
    /// [`FLUSH`] ago and that nobody has put on disk. Others may be there.
    pub async fn cut_power(&self) {
        let pages = |rest: &mut Vec<u8>| {
            if chance(0.5) {
                rest.truncate(below(rest.len() as u64 + 1) as usize);
            }
            rest.chunks_mut(PAGE).filter(|_| chance(0.5)).for_each(|page| page.fill(0));
        };
        self.cut_power_with(pages).await;
    }

    /// Like [`cut_power`](Self::cut_power), but all of these pages are lost, and the file ends
    /// before them. Nothing in it tells that.
    pub async fn cut_short(&self) {
        self.cut_power_with(Vec::clear).await;
    }

    /// Ends the process, and changes what was not on disk.
    async fn cut_power_with(&self, change: impl Fn(&mut Vec<u8>)) {
        self.kill();
        let mut durable = self.synced.get();
        for (at, end) in self.unsynced.take() {
            if at.elapsed() >= FLUSH {
                durable = end;
            }
        }
        let Some(left) = self.left_open.take() else { return };
        let path = format!("{}/volumes/{left}.vol", self.dir());
        let mut content = compio::fs::read(&path).await.expect("reads it");
        let first = (durable as usize).next_multiple_of(PAGE).min(content.len());
        let mut rest = content.split_off(first);
        change(&mut rest);
        content.extend(rest);
        compio::fs::write(&path, content).await.0.expect("writes it");
    }

    /// Leaves half a chunk at the end of the volume that was left open, as a power cut can do. The node must not run. Returns the volume, if there is one.
    pub async fn tear(&self) -> Option<VolumeId> {
        let left = self.left_open.take()?;
        let path = format!("{}/volumes/{left}.vol", self.dir());
        let mut file = compio::fs::OpenOptions::new().write(true).open(path).await.expect("opens it");
        let len = file.metadata().await.expect("has a length").len();
        file.write_all_at(vec![7; 1000], len).await.0.expect("writes it");
        Some(left)
    }

    /// Changes a byte in the data of the first chunk of a volume, as a bad disk does.
    pub async fn rot(&self, volume: VolumeId) {
        // After the header of the volume, and that of the chunk with one CRC
        self.rot_at(volume, 4096 + 68).await;
    }

    /// Lets the disk fail to read a page of a volume, as a bad sector does.
    pub fn break_page(&self, volume: VolumeId, position: u64) {
        let path = format!("{}/volumes/{volume}.vol", self.dir());
        let page = position / PAGE as u64 * PAGE as u64;
        compio_sim::fs::Disk::current().latent_error(path, page, PAGE as u64).expect("it is there");
    }

    /// Changes a byte of a volume.
    pub async fn rot_at(&self, volume: VolumeId, position: u64) {
        let path = format!("{}/volumes/{volume}.vol", self.dir());
        let options = compio::fs::OpenOptions::new().read(true).write(true).to_owned();
        let mut file = options.open(path).await.expect("opens it");
        let BufResult(read, byte) = file.read_exact_at(vec![0], position).await;
        read.expect("it is there");
        file.write_all_at(vec![!byte[0]], position).await.0.expect("writes it");
    }

    /// Writes a volume anew with the number that it had, as happens after the disk was put back
    /// to an older state. All chunks get other data, and only so many are left.
    pub async fn replace(&self, volume: VolumeId, chunks: usize) {
        let path = format!("{}/volumes/{volume}.vol", self.dir());
        let old = compio::fs::read(&path).await.expect("it is there");
        let (shelf, uuid) = (self.shelf_id(), Uuid::from_u128(self.id.get().into()));
        let mut parser = VolumeParser::new(shelf, volume, old.len() as u64);
        parser.push(&old);
        let (mut builder, header) = VolumeBuilder::new(shelf, uuid, volume);
        let mut new = header.to_vec();
        for _ in 0..chunks {
            let Some(chunk) = parser.next_chunk().expect("it is whole") else { break };
            let mut data = chunk.data.expect("the parser has it").to_vec();
            data.iter_mut().for_each(|byte| *byte = !*byte);
            let crc = crc32c::crc32c(&data);
            let (_, bytes) = builder.chunk(chunk.owner, data.into(), crc).expect("it is as before");
            bytes.iter().for_each(|bytes| new.extend_from_slice(bytes));
        }
        builder.finish().0.iter().for_each(|bytes| new.extend_from_slice(bytes));
        compio::fs::write(path, new).await.0.expect("writes it");
    }

    /// Changes the first chunk of a volume as if a newer version had written it: it is whole,
    /// but has a flag that nobody knows.
    pub async fn make_newer(&self, volume: VolumeId) {
        let path = format!("{}/volumes/{volume}.vol", self.dir());
        let mut file =
            compio::fs::OpenOptions::new().read(true).write(true).open(path).await.expect("opens it");
        let BufResult(read, mut header) = file.read_exact_at(vec![0; 64], PAGE as u64).await;
        read.expect("it is there");
        header[4] |= 2;
        let crc = crc32c::crc32c(&header[..60]);
        header[60..].copy_from_slice(&crc.to_le_bytes());
        file.write_all_at(header, PAGE as u64).await.0.expect("writes it");
    }

    /// Gives up the claim of the shelf, as if it was not there yet. The node still writes to
    /// it.
    pub async fn release_shelf(&self) {
        let session = self.session.borrow().clone().expect("it was started");
        session.shelf_release(self.shelf_id()).await.expect("the store works");
    }

    /// Ends the process for good.
    pub fn lose(&self) {
        self.kill();
        self.end_session();
    }

    /// Lets the store forget the process.
    pub fn end_session(&self) {
        if let Some(session) = self.session.take() {
            session.end_session();
        }
    }

    pub fn running(&self) -> Result<Rc<Running>, Error> {
        self.running.borrow().clone().ok_or_else(|| Error::Node(format!("node {} is down", self.id)))
    }

    pub async fn volumes(&self) -> Result<Vec<VolumeInfo>, Error> {
        let running = self.running()?;
        let mut volumes = Vec::new();
        for volume in running.shelf.volume_list().await.map_err(failed)? {
            // The times of simulated files count from the start of the simulation
            let start_ms = if volume.closed { 0 } else { START_MS };
            volumes.push(VolumeInfo {
                key: VolumeKey { shelf: self.shelf_id(), volume: volume.id },
                kind: match volume.kind {
                    ouroblob_shelf::VolumeKind::Data => VolumeKind::Data,
                    ouroblob_shelf::VolumeKind::Parity => VolumeKind::Parity,
                },
                length: volume.len,
                closed_ms: (!volume.in_use).then_some(start_ms + volume.closed_ms),
                is_abandoned: !volume.in_use && !volume.closed,
            });
        }
        Ok(volumes)
    }

    /// Writes a chunk. It is on disk already only if it `is_synced`.
    pub async fn write(
        &self,
        owner: Bytes,
        data: Bytes,
        is_synced: bool,
        frees_space: bool,
    ) -> Result<Offset, Error> {
        let running = self.open_shelf()?;
        self.check_room(frees_space).await?;
        let mut open = running.open.lock().await;
        if let Some(full) = open.take_if(|volume| volume.len() >= FULL) {
            full.close().await.map_err(failed)?;
        }
        if open.is_none() {
            *open = Some(running.shelf.volume_create().await.map_err(failed)?);
            self.unsynced.borrow_mut().clear();
            // Its header
            self.synced.set(PAGE as u64);
        }
        let volume = open.as_ref().expect("it was just opened");
        let crc = crc32c::crc32c(&data);
        let offset = volume.write(owner, data, crc).await.map_err(failed)?;
        if is_synced {
            volume.sync().await.map_err(failed)?;
        }
        // It confirms nothing after its end
        if !self.running().is_ok_and(|now| Rc::ptr_eq(&now, &running)) {
            return Err(Error::Node(format!("node {} is down", self.id)));
        }
        if is_synced {
            self.unsynced.borrow_mut().clear();
            self.synced.set(volume.len());
        } else {
            self.unsynced.borrow_mut().push((Instant::now(), volume.len()));
        }
        Ok(offset)
    }

    /// Closes the volume that is written to, as when it is full.
    pub async fn close(&self) {
        let Ok(running) = self.running() else { return };
        let open = running.open.lock().await.take();
        if let Some(open) = open {
            open.close().await.expect("the disk works");
        }
    }
}

pub fn failed(error: ouroblob_shelf::Error) -> Error {
    Error::Node(error.to_string())
}

/// Like [`failed`], but tells when the disk has something else than it should.
pub fn damaged(volume: VolumeKey) -> impl Fn(ouroblob_shelf::Error) -> Error {
    use ouroblob_shelf::Error::*;
    move |error| match error {
        Damaged { .. } | Invalid { .. } | NoVolume { .. } | NoChunk { .. } | OtherChunk { .. } => {
            Error::Damaged { volume, reason: error.to_string() }
        }
        Newer { .. } => Error::Unknown { volume, reason: error.to_string() },
        error => failed(error),
    }
}
