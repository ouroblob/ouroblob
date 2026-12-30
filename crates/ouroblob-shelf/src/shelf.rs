use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use compio::fs::File;
use compio::fs::OpenOptions;
use ouroblob_types::Disk;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::clock::ms_since_1970;
use crate::clock::now_ms;
use crate::data_writer::DataWriter;
use crate::direct;
use crate::directory::Directory;
use crate::error::Error;
use crate::health::Health;
use crate::health::is_no_room;
use crate::lock::Lock;
use crate::new_file::NewFile;
use crate::parity_writer::ParityWriter;
use crate::raw_volume::RawVolume;
use crate::shelf_meta::ShelfMeta;
use crate::shelf_uuid;
use crate::space::Space;
use crate::volume::Volume;
use crate::volume_header::VolumeHeader;
use crate::volume_kind::VolumeKind;

const META: &str = "shelf.meta";
const NEW_META: &str = "shelf.meta.new";
/// Written to find out whether the disk works. A crash may leave it, cut off.
const PROBE: &str = "probe";
const VOLUMES: &str = "volumes";
const TRASH: &str = "trash";
/// Ends the name of a file that is being created.
pub(crate) const NEW: &str = ".new";
/// Higher numbers of volumes are refused, so that counting on never overflows.
const HIGHEST_VOLUME: u64 = u64::MAX / 2;
/// Made by ext4 at the root of a disk.
const LOST_AND_FOUND: &str = "lost+found";

/// What a shelf is. An existing one must have been created with the same.
#[derive(Clone, Copy, Debug)]
pub struct ShelfOptions {
    /// The id of the shelf in the cluster.
    pub id: ShelfId,
    /// The UUID of its file system.
    pub uuid: Uuid,
    /// The kind of disk it is on.
    pub disk: Disk,
    /// Whether a shelf may be created. Say no to one that had data: if its
    /// directory is empty, the data is gone.
    pub create: bool,
}

/// What a shelf says about itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShelfInfo {
    /// The id of the shelf in the cluster.
    pub id: ShelfId,
    /// The UUID of its file system.
    pub uuid: Uuid,
    /// The kind of disk it is on.
    pub disk: Disk,
}

/// How full a shelf is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// The size of its file system, also of what that keeps for root. It doesn't
    /// change with its use.
    pub total_bytes: u64,
    /// The space that is left on its file system for a normal user.
    pub free_bytes: u64,
    /// The number of volume files, without those in the trash.
    pub volumes: u64,
}

/// What a shelf is busy with, and whether it can take new data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Load {
    /// The space that is left, as in [`Stats`], or 0 if the file system can't
    /// tell.
    pub free_bytes: u64,
    /// The number of volumes that are being written: those of
    /// [`volume_create`](Shelf::volume_create) that aren't closed or dropped
    /// yet, and those that are [reserved](Shelf::volume_reserve), on any thread.
    /// A dropped one counts until what was started is written.
    pub writing: usize,
    /// Whether something couldn't be written or created for lack of room, on any
    /// thread, since [`stats`](Shelf::stats) last found some. There may still be
    /// free bytes: a file system can also run out of files or of space for its
    /// own data, and a quota can be used up.
    pub full: bool,
    /// Whether the disk has failed to take new data since the shelf was opened,
    /// for any thread. Reads may still work, but new data should go elsewhere. A
    /// disk that is full doesn't count as a failing one.
    pub failing: bool,
}

/// What a volume is like now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct VolumeInfo {
    /// Its id.
    pub id: VolumeId,
    /// The length of its file.
    pub len: u64,
    /// Whether it is closed: nothing in it is missing, and nothing will follow.
    /// One that isn't is still written to, or was left by a crash or an error, and
    /// then chunks may be missing or damaged that were written, but not synced.
    pub closed: bool,
    /// Whether it may still be written to: it isn't closed, and its writer is there.
    pub in_use: bool,
    /// When it was closed, in milliseconds since 1970, by the clock of the node. If it
    /// isn't closed, when its file was changed last.
    pub closed_ms: u64,
    /// What it has.
    pub kind: VolumeKind,
}

/// A directory that holds volumes.
///
/// Open it once and clone it to every thread that uses it: the clones are the
/// same shelf. It is locked until the last one is dropped, and nobody writes to a
/// volume of it any more.
#[derive(Clone, Debug)]
pub struct Shelf(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    dir: Directory,
    volumes: Directory,
    trash: Directory,
    info: ShelfInfo,
    next_volume: AtomicU64,
    health: Health,
    /// Every volume that is written to, or reserved, has a clone. So the shelf
    /// stays locked as long as somebody writes.
    lock: Arc<Lock>,
}

impl Shelf {
    /// Opens the shelf in `dir`, or creates one if `dir` is missing or empty and
    /// the options allow it.
    ///
    /// # Errors
    ///
    /// When `dir` has directories of others or no shelf, is open in another process, or holds a
    /// shelf that is damaged or was created with other options. If only what an earlier
    /// process has written can't be put on disk, the shelf is
    /// [`failing`](Load::failing) instead.
    pub async fn open(dir: impl AsRef<Path>, options: ShelfOptions) -> Result<Self, Error> {
        let path = dir.as_ref();
        let missing = || Error::Missing { dir: path.into(), id: options.id };
        let dir = match Directory::open(path).await {
            Err(error) if error.is_not_found() => {
                if !options.create {
                    return Err(missing());
                }
                create_directory(path).await?
            }
            dir => dir?,
        };
        // Before the lock, which would leave a file in a directory of others
        let exists = has_meta(&dir).await?;
        if !exists && !options.create {
            return Err(missing());
        }
        let lock = Lock::take(&dir).await?;
        let meta = if exists || has_meta(&dir).await? {
            read_meta(&dir, options).await?
        } else {
            create_shelf(&dir, options).await?
        };

        // The numbers of deleted volumes must not come back: a stale place
        // would find other data. The highest is always there to be seen, as
        // its file is only removed once there is a higher one.
        let trash = dir.open_dir(TRASH).await?;
        let volumes = dir.open_dir(VOLUMES).await?;
        let (mut highest, mut files) = (0, Vec::new());
        for sub in [&trash, &volumes] {
            files.clear();
            for name in sub.list().await? {
                if is_unfinished(&name) {
                    sub.remove_file(&name).await?;
                } else if let Some(number) = volume_number(&name) {
                    if number > HIGHEST_VOLUME {
                        let path = sub.path_of(&name);
                        return Err(Error::Invalid { path, reason: "the number is too high" });
                    }
                    highest = highest.max(number);
                    files.push(name);
                }
            }
            // An earlier process may have died before its own sync, and what is
            // seen now must stay
            sub.sync().await?;
        }

        // A process that has crashed may have confirmed what only the system has. If the disk
        // doesn't take it, there may still be something to read.
        let health = Health::default();
        if volumes.sync_file_system(&files).await.is_err() {
            health.fail();
        }

        #[cfg_attr(compio_sim, allow(clippy::arc_with_non_send_sync, reason = "a simulation has one thread"))]
        let inner = Arc::new(Inner {
            dir,
            volumes,
            trash,
            info: ShelfInfo { id: meta.id, uuid: meta.uuid, disk: meta.disk },
            next_volume: AtomicU64::new(highest + 1),
            health,
            lock: Arc::new(lock),
        });
        Ok(Self(inner))
    }

    /// Returns the shelf in `dir`, or nothing if one could be created there. It
    /// changes nothing, and it doesn't matter if the shelf is open.
    ///
    /// # Errors
    ///
    /// When `dir` has directories of others, or its shelf is damaged.
    pub async fn find(dir: impl AsRef<Path>) -> Result<Option<ShelfInfo>, Error> {
        let dir = match Directory::open(dir.as_ref()).await {
            Err(error) if error.is_not_found() => return Ok(None),
            dir => dir?,
        };
        if !has_meta(&dir).await? {
            return Ok(None);
        }
        let ShelfMeta { id, uuid, disk } = load_meta(&dir).await?;
        Ok(Some(ShelfInfo { id, uuid, disk }))
    }

    /// Returns the UUID that `dir` has of its own, from
    /// [`uuid_create`](Self::uuid_create), or nothing if it has none. If there is a
    /// shelf, that is its UUID.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or what it says is damaged.
    pub async fn uuid_find(dir: impl AsRef<Path>) -> Result<Option<Uuid>, Error> {
        own_uuid(&Directory::open(dir.as_ref()).await?).await
    }

    /// Returns the UUID that `dir` has of its own, and gives it one if it has none.
    /// The directory keeps it wherever it goes.
    ///
    /// It is for a directory that has to share its file system with other shelves,
    /// and so can't be known by the UUID of that.
    ///
    /// # Errors
    ///
    /// When `dir` doesn't exist, or has directories of others. When another
    /// process does the same just now.
    pub async fn uuid_create(dir: impl AsRef<Path>) -> Result<Uuid, Error> {
        let dir = Directory::open(dir.as_ref()).await?;
        // Leaves nothing in a directory of others
        has_meta(&dir).await?;
        let uuid = match own_uuid(&dir).await? {
            Some(uuid) => uuid,
            None => {
                let _lock = Lock::take(&dir).await?;
                // Another process may have been faster
                match own_uuid(&dir).await? {
                    Some(uuid) => uuid,
                    None => shelf_uuid::create(&dir).await?,
                }
            }
        };
        // Also if it was there: whoever wrote it may have died before this
        dir.sync().await?;
        Ok(uuid)
    }

    /// Returns what the shelf is.
    pub fn info(&self) -> &ShelfInfo {
        &self.0.info
    }

    /// Returns how full the shelf is, once a small write to its disk has worked. So
    /// this waits as long as the disk hangs. If there is no room for that write,
    /// the shelf is [`full`](Load::full); if there is, it isn't any more.
    ///
    /// In a simulation, the disk has 1 TiB, and is empty unless the test says
    /// otherwise.
    ///
    /// # Errors
    ///
    /// When the file system fails. If that was the write, the shelf is
    /// [`failing`](Load::failing) from now on, as after any other write.
    pub async fn stats(&self) -> Result<Stats, Error> {
        self.probe().await?;
        let space = self.space()?;
        let names = self.0.volumes.list().await?;
        let count = names.iter().filter(|name| volume_number(name).is_some()).count();
        Ok(Stats { total_bytes: space.total, free_bytes: space.free, volumes: count as u64 })
    }

    /// Writes to the disk. The space and the names of the volumes come from
    /// memory, also when the disk hangs or is gone.
    async fn probe(&self) -> Result<(), Error> {
        let errors: Vec<_> = self.0.dir.probe(PROBE).await.into_iter().filter_map(Result::err).collect();
        if errors.is_empty() {
            self.0.health.clear_full();
        }
        errors.iter().for_each(|error| self.0.health.note(error));
        // If there is just no room, the disk works, and `full` tells the rest
        match errors.into_iter().find(|error| !is_no_room(error)) {
            Some(error) => Err(Error::io(self.0.dir.path_of(PROBE))(error)),
            None => Ok(()),
        }
    }

    /// Returns what the shelf is busy with, and whether it can take new data. This
    /// never waits for the disk.
    pub fn load(&self) -> Load {
        // Before the rest: a writer notes its error, and then it ends. One is the
        // shelf's own.
        let writing = Arc::strong_count(&self.0.lock) - 1;
        let free_bytes = self.space().map_or(0, |space| space.free);
        Load { free_bytes, writing, full: self.0.health.full(), failing: self.0.health.failing() }
    }

    /// Sets the space that is left on a simulated disk.
    #[cfg(compio_sim)]
    pub fn set_free_bytes(&self, bytes: u64) {
        self.0.lock.set_free_bytes(bytes);
    }

    fn space(&self) -> Result<Space, Error> {
        self.0.lock.space().map_err(Error::io(self.0.dir.path()))
    }

    /// Promises to create a volume soon, on this thread or another one. It counts
    /// as [`writing`](Load::writing) from now on, so that others can go elsewhere.
    pub fn volume_reserve(&self) -> Reservation {
        Reservation { shelf: self.clone(), lock: self.0.lock.clone() }
    }

    /// Creates a volume, for the calling thread to write to.
    ///
    /// Its file is on disk when this returns.
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn volume_create(&self) -> Result<Volume, Error> {
        self.volume_reserve().volume_create().await
    }

    /// Returns the id of a new volume.
    pub(crate) fn next_id(&self) -> VolumeId {
        // Only its uniqueness matters
        VolumeId::new(self.0.next_volume.fetch_add(1, Ordering::Relaxed))
    }

    /// Returns the directory with the volumes.
    pub(crate) fn volumes(&self) -> &Directory {
        &self.0.volumes
    }

    /// Notes why something couldn't be written.
    pub(crate) fn note(&self, error: &Error) {
        if let Error::Io { source, .. } = error {
            self.0.health.note(source);
        }
    }

    async fn create(&self, lock: Arc<Lock>) -> Result<Volume, Error> {
        let id = self.next_id();
        let volumes = &self.0.volumes;
        // Under its final name, a file is always whole
        let name = volume_name(id);
        let new_name = name.clone() + NEW;
        let header = VolumeHeader { shelf: self.0.info.uuid, id, created_ms: now_ms() };
        let created = async {
            let health = self.0.health.clone();
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            let file = volumes.open_file(&new_name, &options).await?;
            let path = volumes.path_of(&name);
            let volume = Volume::create(file, path, self.0.info.id, header, lock, health).await?;
            // Not a rename, which would replace a volume that is there
            volumes.hard_link(&new_name, &name).await?;
            volumes.remove_file(&new_name).await?;
            Ok(volume)
        };
        let volume = match created.await {
            Ok(volume) => volume,
            Err(error) => {
                // If this fails too, the next open does it
                let _ = volumes.remove_file(&new_name).await;
                return Err(error);
            }
        };
        volumes.sync().await?;
        Ok(volume)
    }

    /// Opens an existing volume to read it, also while another thread writes to
    /// it.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, or its header is damaged.
    pub async fn volume_open(&self, id: VolumeId) -> Result<Volume, Error> {
        let info = &self.0.info;
        let (file, path) = self.open_file(id).await?;
        Volume::open(file, path, info.id, info.uuid, id).await
    }

    /// Opens a volume to read its bytes as they are, past the page cache of the system.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, it may still be written to, or it can't be read.
    pub async fn volume_open_raw(&self, id: VolumeId) -> Result<RawVolume, Error> {
        let (cached, path) = self.open_file(id).await?;
        let (len, footer) = Volume::inspect(&cached, self.0.info.uuid, id).await.map_err(Error::io(&path))?;
        if footer.is_none() && self.0.lock.is_written(id) {
            return Err(Error::NotClosed { dir: self.0.dir.path().into(), id });
        }
        let file = direct::open(&self.0.volumes, &volume_name(id), OpenOptions::new().read(true)).await?;
        let start = Offset { shelf: self.0.info.id, volume: id, position: 0 };
        RawVolume::open(file, &cached, path, start, len, footer).await
    }

    /// Returns the ids of all volumes, sorted, without those in the trash. This is quicker
    /// than [`volume_list`](Self::volume_list), which looks into each file.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn volume_ids(&self) -> Result<Vec<VolumeId>, Error> {
        let names = self.0.volumes.list().await?;
        let mut numbers: Vec<_> = names.iter().filter_map(|name| volume_number(name)).collect();
        numbers.sort_unstable();
        Ok(numbers.into_iter().map(VolumeId::new).collect())
    }

    /// Returns all volumes, sorted by their id, without those in the trash.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn volume_list(&self) -> Result<Vec<VolumeInfo>, Error> {
        let ids = self.volume_ids().await?;
        let mut volumes = Vec::with_capacity(ids.len());
        for id in ids {
            match self.volume_info(id).await {
                Ok(info) => volumes.push(info),
                // Deleted in the meantime
                Err(Error::NoVolume { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(volumes)
    }

    /// Moves a volume to the trash. It is there for good when this returns.
    ///
    /// It must be closed, unless nobody can write to it any more, as after a crash or an
    /// error.
    ///
    /// After an error or a crash, call it again: a volume that is in the trash
    /// already is fine.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, not even in the trash, or the file
    /// can't be moved. When it may still be written to.
    pub async fn volume_delete(&self, id: VolumeId) -> Result<(), Error> {
        if self.0.lock.is_written(id) {
            match self.volume_info(id).await {
                Ok(VolumeInfo { closed: false, .. }) => {
                    return Err(Error::NotClosed { dir: self.0.dir.path().into(), id });
                }
                // It may be in the trash already
                Ok(_) | Err(Error::NoVolume { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        let (volumes, trash, name) = (&self.0.volumes, &self.0.trash, volume_name(id));
        match volumes.rename(&name, trash, &name).await {
            // After a crash the file may have both names, and then the move does
            // nothing
            Ok(()) => volumes.remove_file(&name).await?,
            Err(error) if error.is_not_found() => {
                if !trash.has(&name).await? {
                    return Err(Error::NoVolume { dir: self.0.dir.path().into(), id });
                }
            }
            Err(error) => return Err(error),
        }
        // The new name first: a crash must not leave the file without one
        trash.sync().await?;
        volumes.sync().await
    }

    /// Removes the volumes for good that were moved to the trash at least `min_age`
    /// ago, and returns how many.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn trash_clean(&self, min_age: Duration) -> Result<usize, Error> {
        let (volumes, trash) = (&self.0.volumes, &self.0.trash);
        let mut old = Vec::new();
        for name in trash.list().await? {
            // One whose time is still to come isn't old
            let age = trash.changed(&name).await?.and_then(|changed| changed.elapsed().ok());
            if let Some(number) = volume_number(&name).filter(|_| age.is_some_and(|age| age >= min_age)) {
                old.push((number, name));
            }
        }
        if old.is_empty() {
            return Ok(0);
        }
        // The one with the highest number stays, as it keeps the number from being
        // used again
        let mut highest = 0;
        for sub in [volumes, trash] {
            let names = sub.list().await?;
            highest = names.iter().filter_map(|name| volume_number(name)).fold(highest, u64::max);
        }
        old.retain(|(number, _)| *number < highest);
        // Often only that one is old, and then nothing has to be written
        if old.is_empty() {
            return Ok(0);
        }
        // A crash must not take away its name
        volumes.sync().await?;
        trash.sync().await?;
        for (_, name) in &old {
            trash.remove_file(name).await?;
        }
        Ok(old.len())
    }

    /// Returns what a volume is like now.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, or it can't be read.
    pub async fn volume_info(&self, id: VolumeId) -> Result<VolumeInfo, Error> {
        let (file, path) = self.open_file(id).await?;
        let looked_at = async {
            let (len, footer) = Volume::inspect(&file, self.0.info.uuid, id).await?;
            let closed_ms = match &footer {
                Some(footer) => footer.closed_ms,
                None => ms_since_1970(file.metadata().await?.modified()?),
            };
            Ok((len, footer, closed_ms))
        };
        let (len, footer, closed_ms) = looked_at.await.map_err(Error::io(path))?;
        let closed = footer.is_some();
        // Every volume with parity has a footer
        let kind = footer.map_or(VolumeKind::Data, |footer| footer.kind());
        Ok(VolumeInfo { id, len, closed, in_use: !closed && self.0.lock.is_written(id), closed_ms, kind })
    }

    /// Opens the file of a volume to read it.
    async fn open_file(&self, id: VolumeId) -> Result<(File, PathBuf), Error> {
        let (volumes, name) = (&self.0.volumes, volume_name(id));
        match volumes.open_file(&name, OpenOptions::new().read(true)).await {
            Ok(file) => Ok((file, volumes.path_of(&name))),
            Err(error) if error.is_not_found() => Err(Error::NoVolume { dir: self.0.dir.path().into(), id }),
            Err(error) => Err(error),
        }
    }
}

/// A volume that will be created on a shelf, from [`Shelf::volume_reserve`]. Dropping it
/// breaks the promise.
#[derive(Debug)]
pub struct Reservation {
    shelf: Shelf,
    lock: Arc<Lock>,
}

impl Reservation {
    /// Returns the shelf that gets the volume.
    pub fn shelf(&self) -> &Shelf {
        &self.shelf
    }

    /// Creates the volume, like [`Shelf::volume_create`].
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn volume_create(self) -> Result<Volume, Error> {
        // Counts as being written until its error is noted
        let volume = self.shelf.create(self.lock.clone()).await;
        volume.inspect_err(|error| self.shelf.note(error))
    }

    /// Starts a volume with chunks that is written from its start to its end, past the
    /// page cache of the system.
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn data_writer(self) -> Result<DataWriter, Error> {
        let file = NewFile::create(self.shelf.clone(), self.lock.clone()).await;
        DataWriter::new(file.inspect_err(|error| self.shelf.note(error))?).await
    }

    /// Starts a volume with parity, past the page cache of the system.
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn parity_writer(self) -> Result<ParityWriter, Error> {
        let file = NewFile::create(self.shelf.clone(), self.lock.clone()).await;
        ParityWriter::new(file.inspect_err(|error| self.shelf.note(error))?).await
    }
}

/// Creates a directory, unless it exists, and opens it. The one above it must
/// exist.
async fn create_directory(path: &Path) -> Result<Directory, Error> {
    match compio::fs::create_dir(path).await {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(Error::io(path)(error)),
        _ => Directory::open(path).await,
    }
}

/// Whether `dir` holds a shelf; if not, it must be fit for a new one, without directories
/// of others. Linux can't list what is in it without making a thread wait for the disk, so
/// single files of others aren't found.
async fn has_meta(dir: &Directory) -> Result<bool, Error> {
    if dir.has(META).await? {
        return Ok(true);
    }
    let Some(directories) = dir.count_directories().await? else { return Ok(false) };
    let mut own = 0;
    for name in [VOLUMES, TRASH, LOST_AND_FOUND] {
        own += u64::from(dir.has(name).await?);
    }
    if directories > own {
        return Err(Error::NotAShelf { dir: dir.path().into(), found: "other directories".into() });
    }
    Ok(false)
}

/// Returns the UUID of a directory that has one of its own.
async fn own_uuid(dir: &Directory) -> Result<Option<Uuid>, Error> {
    if let Some(uuid) = shelf_uuid::read(dir).await? {
        return Ok(Some(uuid));
    }
    // It may have become a shelf without that file
    match load_meta(dir).await {
        Ok(meta) => Ok(Some(meta.uuid)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error),
    }
}

async fn load_meta(dir: &Directory) -> Result<ShelfMeta, Error> {
    let content = dir.read(META).await?;
    ShelfMeta::decode(&content).map_err(|reason| Error::Invalid { path: dir.path_of(META), reason })
}

/// Reads what the shelf is, which must be what the options say.
async fn read_meta(dir: &Directory, options: ShelfOptions) -> Result<ShelfMeta, Error> {
    let meta = load_meta(dir).await?;
    if (meta.id, meta.uuid, meta.disk) != (options.id, options.uuid, options.disk) {
        return Err(Error::Mismatch {
            dir: dir.path().into(),
            expected: format!("{} ({}, {})", options.id, options.uuid, options.disk),
            found: format!("{} ({}, {})", meta.id, meta.uuid, meta.disk),
        });
    }
    // An earlier open may have died between the rename and its sync
    dir.sync().await?;
    Ok(meta)
}

/// Creates the shelf. `shelf.meta` comes last, and whole: a directory that has
/// it has everything else, and its own name is durable.
async fn create_shelf(dir: &Directory, options: ShelfOptions) -> Result<ShelfMeta, Error> {
    dir.open_dir("..").await?.sync().await?;
    for sub in [VOLUMES, TRASH] {
        // This fails if there is something in it, as when the shelf has lost its `shelf.meta`
        match dir.remove_dir(sub).await {
            Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::DirectoryNotEmpty => {
                return Err(Error::NotAShelf { dir: dir.path().into(), found: format!("files in {sub}") });
            }
            result => result?,
        }
        dir.create_dir(sub).await?;
    }
    let meta = ShelfMeta { id: options.id, uuid: options.uuid, disk: options.disk };
    dir.remove_file(NEW_META).await?;
    dir.create_file(NEW_META, meta.encode()).await?;
    dir.sync().await?;
    dir.rename(NEW_META, dir, META).await?;
    dir.sync().await?;
    Ok(meta)
}

/// The number in the name of a volume file, such as `42.vol`.
fn volume_number(name: &str) -> Option<u64> {
    let number = name.strip_suffix(".vol")?.parse().ok()?;
    // Not `007.vol` or `+7.vol`
    (volume_name(VolumeId::new(number)) == name).then_some(number)
}

pub(crate) fn volume_name(id: VolumeId) -> String {
    format!("{id}.vol")
}

/// Whether it is the name of a volume whose creation didn't finish.
fn is_unfinished(name: &str) -> bool {
    name.strip_suffix(NEW).is_some_and(|name| volume_number(name).is_some())
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/shelf.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/shelf_sim.rs"]
mod sim_tests;
