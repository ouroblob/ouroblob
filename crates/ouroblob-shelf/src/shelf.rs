use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use compio::fs::File;
use compio::fs::OpenOptions;
use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::clock::now_ms;
use crate::directory;
use crate::error::Error;
use crate::health::Health;
use crate::health::is_no_room;
use crate::lock::LOCK;
use crate::lock::Lock;
use crate::shelf_meta::ShelfMeta;
use crate::space::Space;
use crate::volume::Volume;
use crate::volume_header::VolumeHeader;

const META: &str = "shelf.meta";
const NEW_META: &str = "shelf.meta.new";
/// Written to find out whether the disk works. A crash may leave it, cut off.
const PROBE: &str = "probe";
const VOLUMES: &str = "volumes";
const TRASH: &str = "trash";
/// Ends the name of a file that is being created.
const NEW: &str = ".new";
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
    /// One that isn't is still written to, or was left by a crash or an error.
    pub closed: bool,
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
    dir: PathBuf,
    info: ShelfInfo,
    /// The first id that this process gives out. Nobody writes to a volume with
    /// a lower one any more.
    first_new: u64,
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
    /// When `dir` has other files or no shelf, is open in another process, or holds a
    /// shelf that is damaged or was created with other options.
    pub async fn open(dir: impl AsRef<Path>, options: ShelfOptions) -> Result<Self, Error> {
        let dir = dir.as_ref();
        // Before the lock, which would leave a file in a directory of others
        let exists = find_meta(dir).await?;
        if !exists {
            if !options.create {
                return Err(Error::Missing { dir: dir.into(), id: options.id });
            }
            directory::create(dir).await.map_err(Error::io(dir))?;
        }
        let lock = Lock::take(dir).await?;
        let meta = if exists || find_meta(dir).await? {
            read_meta(dir, options).await?
        } else {
            create_shelf(dir, options).await?
        };

        // The numbers of deleted volumes must not come back: a stale place
        // would find other data. The highest is always there to be seen, as
        // its file is only removed once there is a higher one.
        let mut highest = 0;
        for sub in [TRASH, VOLUMES] {
            let sub = dir.join(sub);
            let names = directory::list(&sub).await.map_err(Error::io(&sub))?;
            for name in names {
                let path = sub.join(&name);
                if is_unfinished(&name) {
                    directory::remove_file(&path).await.map_err(Error::io(&path))?;
                } else if let Some(number) = volume_number(&name) {
                    if number > HIGHEST_VOLUME {
                        return Err(Error::Invalid { path, reason: "the number is too high" });
                    }
                    highest = highest.max(number);
                }
            }
            // An earlier process may have died before its own sync, and what is
            // seen now must stay
            directory::sync(&sub).await.map_err(Error::io(&sub))?;
        }

        Ok(Self(Arc::new(Inner {
            dir: dir.to_path_buf(),
            info: ShelfInfo { id: meta.id, uuid: meta.uuid, disk: meta.disk },
            first_new: highest + 1,
            next_volume: AtomicU64::new(highest + 1),
            health: Health::default(),
            lock: Arc::new(lock),
        })))
    }

    /// Returns the shelf in `dir`, or nothing if one could be created there. It
    /// changes nothing, and it doesn't matter if the shelf is open.
    ///
    /// # Errors
    ///
    /// When `dir` has other files but no shelf, or its shelf is damaged.
    pub async fn find(dir: impl AsRef<Path>) -> Result<Option<ShelfInfo>, Error> {
        let dir = dir.as_ref();
        if !find_meta(dir).await? {
            return Ok(None);
        }
        let ShelfMeta { id, uuid, disk } = load_meta(dir).await?;
        Ok(Some(ShelfInfo { id, uuid, disk }))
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
        let volumes = self.0.dir.join(VOLUMES);
        let names = directory::list(&volumes).await.map_err(Error::io(&volumes))?;
        let count = names.iter().filter(|name| volume_number(name).is_some()).count();
        Ok(Stats { total_bytes: space.total, free_bytes: space.free, volumes: count as u64 })
    }

    /// Writes to the disk. The space and the names of the volumes come from
    /// memory, also when the disk hangs or is gone.
    async fn probe(&self) -> Result<(), Error> {
        let path = self.0.dir.join(PROBE);
        let errors: Vec<_> = directory::probe(&path).await.into_iter().filter_map(Result::err).collect();
        if errors.is_empty() {
            self.0.health.clear_full();
        }
        errors.iter().for_each(|error| self.0.health.note(error));
        // If there is just no room, the disk works, and `full` tells the rest
        match errors.into_iter().find(|error| !is_no_room(error)) {
            Some(error) => Err(Error::io(path)(error)),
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
        self.0.lock.space().map_err(Error::io(&self.0.dir))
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

    async fn create(&self, lock: Arc<Lock>) -> Result<Volume, Error> {
        // Only the uniqueness of the id matters
        let id = VolumeId::new(self.0.next_volume.fetch_add(1, Ordering::Relaxed));
        let volumes = self.0.dir.join(VOLUMES);
        // Under its final name, a file is always whole
        let path = volumes.join(volume_name(id));
        let new_path = volumes.join(volume_name(id) + NEW);
        let header = VolumeHeader { shelf: self.0.info.uuid, id, created_ms: now_ms() };
        let created = async {
            let health = self.0.health.clone();
            let mut options = OpenOptions::new();
            options.read(true).write(true).create_new(true);
            let file = options.open(&new_path).await.map_err(Error::io(&new_path))?;
            let volume = Volume::create(file, path.clone(), self.0.info.id, header, lock, health).await?;
            // Not a rename, which would replace a volume that is there: another
            // disk may have been mounted here
            compio::fs::hard_link(&new_path, &path).await.map_err(Error::io(&path))?;
            directory::remove_file(&new_path).await.map_err(Error::io(&new_path))?;
            Ok(volume)
        };
        let volume = match created.await {
            Ok(volume) => volume,
            Err(error) => {
                // If this fails too, the next open does it
                let _ = directory::remove_file(&new_path).await;
                return Err(error);
            }
        };
        directory::sync(&volumes).await.map_err(Error::io(&volumes))?;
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

    /// Returns all volumes, sorted by their id, without those in the trash.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn volume_list(&self) -> Result<Vec<VolumeInfo>, Error> {
        let dir = self.0.dir.join(VOLUMES);
        let names = directory::list(&dir).await.map_err(Error::io(&dir))?;
        let mut numbers: Vec<_> = names.iter().filter_map(|name| volume_number(name)).collect();
        numbers.sort_unstable();
        let mut volumes = Vec::with_capacity(numbers.len());
        for id in numbers.into_iter().map(VolumeId::new) {
            match self.inspect(id).await {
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
    /// It must be closed, unless it was left by an earlier process, which can't
    /// write to it any more.
    ///
    /// After an error or a crash, call it again: a volume that is in the trash
    /// already is fine.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, not even in the trash, or the file
    /// can't be moved. When it isn't closed.
    pub async fn volume_delete(&self, id: VolumeId) -> Result<(), Error> {
        if id.get() >= self.0.first_new {
            match self.inspect(id).await {
                Ok(VolumeInfo { closed: false, .. }) => {
                    return Err(Error::NotClosed { dir: self.0.dir.clone(), id });
                }
                // It may be in the trash already
                Ok(_) | Err(Error::NoVolume { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        let (volumes, trash) = (self.0.dir.join(VOLUMES), self.0.dir.join(TRASH));
        let (path, trashed) = (volumes.join(volume_name(id)), trash.join(volume_name(id)));
        match compio::fs::rename(&path, &trashed).await {
            // After a crash the file may have both names, and then the rename
            // does nothing
            Ok(()) => directory::remove_file(&path).await.map_err(Error::io(&path))?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                match compio::fs::metadata(&trashed).await {
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        return Err(Error::NoVolume { dir: self.0.dir.clone(), id });
                    }
                    Err(error) => return Err(Error::io(trashed)(error)),
                }
            }
            Err(error) => return Err(Error::io(path)(error)),
        }
        // The new name first: a crash must not leave the file without one
        for dir in [trash, volumes] {
            directory::sync(&dir).await.map_err(Error::io(&dir))?;
        }
        Ok(())
    }

    async fn inspect(&self, id: VolumeId) -> Result<VolumeInfo, Error> {
        let (file, path) = self.open_file(id).await?;
        let (len, closed) = Volume::inspect(&file, self.0.info.uuid, id).await.map_err(Error::io(path))?;
        Ok(VolumeInfo { id, len, closed })
    }

    /// Opens the file of a volume to read it.
    async fn open_file(&self, id: VolumeId) -> Result<(File, PathBuf), Error> {
        let path = self.0.dir.join(VOLUMES).join(volume_name(id));
        match File::open(&path).await {
            Ok(file) => Ok((file, path)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Err(Error::NoVolume { dir: self.0.dir.clone(), id })
            }
            Err(error) => Err(Error::io(path)(error)),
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
        if let Err(Error::Io { source, .. }) = &volume {
            self.shelf.0.health.note(source);
        }
        volume
    }
}

/// Whether `dir` holds a shelf; if not, it must be fit for a new one: missing,
/// empty, or with what a creation that didn't finish left.
async fn find_meta(dir: &Path) -> Result<bool, Error> {
    let names = match directory::list(dir).await {
        Ok(names) => names,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(Error::io(dir)(error)),
    };
    if names.iter().any(|name| name == META) {
        return Ok(true);
    }
    for name in names {
        match name.as_str() {
            LOCK | PROBE | NEW_META | LOST_AND_FOUND => {}
            VOLUMES | TRASH => {
                let sub = dir.join(&name);
                if let Some(file) = directory::list(&sub).await.map_err(Error::io(&sub))?.first() {
                    return Err(Error::NotAShelf { dir: dir.into(), found: format!("{name}/{file}") });
                }
            }
            _ => return Err(Error::NotAShelf { dir: dir.into(), found: name }),
        }
    }
    Ok(false)
}

async fn load_meta(dir: &Path) -> Result<ShelfMeta, Error> {
    let path = dir.join(META);
    let content = compio::fs::read(&path).await.map_err(Error::io(&path))?;
    ShelfMeta::decode(&content).map_err(|reason| Error::Invalid { path, reason })
}

/// Reads what the shelf is, which must be what the options say.
async fn read_meta(dir: &Path, options: ShelfOptions) -> Result<ShelfMeta, Error> {
    let meta = load_meta(dir).await?;
    if (meta.id, meta.uuid, meta.disk) != (options.id, options.uuid, options.disk) {
        return Err(Error::Mismatch {
            dir: dir.into(),
            expected: format!("{} ({}, {})", options.id, options.uuid, options.disk),
            found: format!("{} ({}, {})", meta.id, meta.uuid, meta.disk),
        });
    }
    // An earlier open may have died between the rename and its sync
    directory::sync(dir).await.map_err(Error::io(dir))?;
    Ok(meta)
}

/// Creates the shelf. `shelf.meta` comes last, and whole: a directory that has
/// it has everything else, and its own name is durable.
async fn create_shelf(dir: &Path, options: ShelfOptions) -> Result<ShelfMeta, Error> {
    // Not `dir.parent()`, which is wrong for a link and empty for `disk1`
    let parent = dir.join("..");
    directory::sync(&parent).await.map_err(Error::io(&parent))?;
    for sub in [VOLUMES, TRASH] {
        let sub = dir.join(sub);
        directory::create(&sub).await.map_err(Error::io(&sub))?;
    }
    let meta = ShelfMeta { id: options.id, uuid: options.uuid, disk: options.disk };
    let (new_path, path) = (dir.join(NEW_META), dir.join(META));
    directory::remove_file(&new_path).await.map_err(Error::io(&new_path))?;
    directory::create_file(&new_path, meta.encode()).await.map_err(Error::io(&new_path))?;
    directory::sync(dir).await.map_err(Error::io(dir))?;
    compio::fs::rename(&new_path, &path).await.map_err(Error::io(&path))?;
    directory::sync(dir).await.map_err(Error::io(dir))?;
    Ok(meta)
}

/// The number in the name of a volume file, such as `42.vol`.
fn volume_number(name: &str) -> Option<u64> {
    let number = name.strip_suffix(".vol")?.parse().ok()?;
    // Not `007.vol` or `+7.vol`
    (volume_name(VolumeId::new(number)) == name).then_some(number)
}

fn volume_name(id: VolumeId) -> String {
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
