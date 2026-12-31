use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use compio::fs::File;
use compio::fs::OpenOptions;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::future::select;
use futures_util::stream;
use ouroblob_types::Disk;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::direct;
use crate::direct::DataWriter;
use crate::direct::ParityWriter;
use crate::direct::RawVolume;
use crate::directory::Directory;
use crate::error::Error;
use crate::format::PAGE;
use crate::format::ShelfMeta;
use crate::format::VolumeHeader;
use crate::format::VolumeKind;
use crate::format::ms_since_1970;
use crate::format::now_ms;
use crate::lock::Health;
use crate::lock::Lock;
use crate::lock::is_no_room;
use crate::lock::is_of_the_disk;
use crate::volume::Volume;
use crate::volume_names::VolumeNames;

/// The name of the file with the UUID of a directory.
const UUID: &str = "shelf.uuid";
const NEW_UUID: &str = "shelf.uuid.new";
const META: &str = "shelf.meta";
const NEW_META: &str = "shelf.meta.new";
/// Written to find out whether the disk works. A crash may leave it, cut off.
const PROBE: &str = "probe";
const VOLUMES: &str = "volumes";
const TRASH: &str = "trash";
/// Has the list of volumes. It is not next to `shelf.meta`, so that all that is written while a
/// shelf is open is in a directory that only a shelf has.
const INDEX: &str = "index";
/// How many volumes are read at the same time to find out whether that works.
const READS: usize = 16;
/// Ends the name of a file that is being created.
pub(crate) const NEW: &str = ".new";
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
    index: Directory,
    info: ShelfInfo,
    names: VolumeNames,
    health: Health,
    /// The closed volumes that the disk could not read when it was last asked.
    unread: Mutex<BTreeSet<VolumeId>>,
    /// Every volume that is written to, or reserved, has a clone. So the shelf
    /// stays locked as long as somebody writes.
    lock: Arc<Lock>,
    /// The volumes in the trash that were moved there in the future, since a clock was wrong, and
    /// when they were first seen.
    from_later: Mutex<BTreeMap<VolumeId, Instant>>,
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
        let dir = match Directory::open(path).await {
            Err(error) if error.is_not_found() => {
                if !options.create {
                    return Err(Error::Missing { dir: path.into(), id: options.id });
                }
                match compio::fs::create_dir(path).await {
                    Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                        return Err(Error::io(path)(error));
                    }
                    _ => Directory::open(path).await?,
                }
            }
            dir => dir?,
        };
        Self::open_in(dir, options).await
    }

    /// Like [`open`](Self::open), for a directory that is open. Nothing is written anywhere
    /// else, also if another disk is at its path now.
    ///
    /// # Errors
    ///
    /// As for [`open`](Self::open).
    pub async fn open_in(dir: Directory, options: ShelfOptions) -> Result<Self, Error> {
        let missing = || Error::Missing { dir: dir.path().into(), id: options.id };
        // Before the lock, which would leave a file in a directory of others
        let exists = has_meta(&dir).await?;
        if !exists && !options.create {
            return Err(missing());
        }
        let lock = Lock::take(&dir).await?;
        let ShelfOptions { id, uuid, disk, .. } = options;
        if exists || has_meta(&dir).await? {
            let meta = load_meta(&dir).await?;
            if (meta.id, meta.uuid, meta.disk) != (id, uuid, disk) {
                return Err(Error::Mismatch {
                    dir: dir.path().into(),
                    expected: format!("{id} ({uuid}, {disk})"),
                    found: format!("{} ({}, {})", meta.id, meta.uuid, meta.disk),
                });
            }
        } else {
            // `shelf.meta` comes last, and whole: a directory that has it has everything else,
            // and its own name is durable
            dir.open_dir("..").await?.sync().await?;
            for sub in [VOLUMES, TRASH] {
                // This fails if there is something in it, as when the shelf has lost its
                // `shelf.meta`
                match dir.remove_dir(sub).await {
                    Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::DirectoryNotEmpty => {
                        let found = format!("files in {sub}");
                        return Err(Error::NotAShelf { dir: dir.path().into(), found });
                    }
                    result => result?,
                }
                dir.create_dir(sub).await?;
            }
            dir.create_dir(INDEX).await?;
            let index = dir.open_dir(INDEX).await?;
            VolumeNames::create(&index).await?;
            index.sync().await?;
            dir.remove_file(NEW_META).await?;
            dir.create_file(NEW_META, ShelfMeta { id, uuid, disk }.encode()).await?;
            dir.sync().await?;
            dir.rename(NEW_META, &dir, META).await?;
        }
        // Also if it was there: an earlier open may have died between the rename and this
        dir.sync().await?;

        let trash = dir.open_dir(TRASH).await?;
        let volumes = dir.open_dir(VOLUMES).await?;
        let index = dir.open_dir(INDEX).await?;
        let (names, all_synced) = VolumeNames::open(&index, &volumes, &trash).await?;
        // An earlier process may have died before its own sync, and what is seen now must stay
        index.sync().await?;
        trash.sync().await?;
        volumes.sync().await?;
        // There may still be something to read
        let health = Health::default();
        if !all_synced {
            health.fail();
        }

        #[cfg_attr(compio_sim, allow(clippy::arc_with_non_send_sync, reason = "a simulation has one thread"))]
        let inner = Arc::new(Inner {
            dir,
            volumes,
            trash,
            index,
            info: ShelfInfo { id, uuid, disk },
            names,
            health,
            unread: Mutex::default(),
            lock: Arc::new(lock),
            from_later: Mutex::default(),
        });
        Ok(Self(inner))
    }

    /// Returns the shelf in `dir`, or nothing if one could be created there. It
    /// changes nothing, and it doesn't matter if the shelf is open.
    ///
    /// # Errors
    ///
    /// When `dir` has directories of others, or its shelf is damaged.
    pub async fn find(dir: &Directory) -> Result<Option<ShelfInfo>, Error> {
        if !has_meta(dir).await? {
            return Ok(None);
        }
        let ShelfMeta { id, uuid, disk } = load_meta(dir).await?;
        Ok(Some(ShelfInfo { id, uuid, disk }))
    }

    /// Returns the UUID that `dir` has of its own, from
    /// [`uuid_create`](Self::uuid_create), or nothing if it has none. If there is a
    /// shelf, that is its UUID.
    ///
    /// # Errors
    ///
    /// When `dir` can't be read, or what it says is damaged.
    pub async fn uuid_find(dir: &Directory) -> Result<Option<Uuid>, Error> {
        own_uuid(dir).await
    }

    /// Returns the UUID that `dir` has of its own, and gives it one if it has none.
    /// The directory keeps it wherever it goes.
    ///
    /// It is for a directory that has to share its file system with other shelves,
    /// and so can't be known by the UUID of that.
    ///
    /// # Errors
    ///
    /// When `dir` has directories of others. When another process does the same just now.
    pub async fn uuid_create(dir: &Directory) -> Result<Uuid, Error> {
        // Leaves nothing in a directory of others
        has_meta(dir).await?;
        let uuid = match own_uuid(dir).await? {
            Some(uuid) => uuid,
            None => {
                let _lock = Lock::take(dir).await?;
                // Another process may have been faster
                match own_uuid(dir).await? {
                    Some(uuid) => uuid,
                    None => {
                        // The directory may be a new one, whose name isn't durable yet
                        dir.open_dir("..").await?.sync().await?;
                        let uuid = Uuid::new_v4();
                        // An earlier process may have died before it was done
                        dir.remove_file(NEW_UUID).await?;
                        dir.create_file(NEW_UUID, format!("{uuid}\n").into()).await?;
                        // Under its final name, the file is always whole
                        dir.rename(NEW_UUID, dir, UUID).await?;
                        uuid
                    }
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
        // The space and the names of the volumes come from memory, also when the disk hangs or
        // is gone
        let errors: Vec<_> = self.0.dir.probe(PROBE).await.into_iter().filter_map(Result::err).collect();
        if errors.is_empty() {
            self.0.health.clear_full();
        }
        errors.iter().for_each(|error| self.0.health.note(error));
        // If there is just no room, the disk works, and `full` tells the rest
        if let Some(error) = errors.into_iter().find(|error| !is_no_room(error)) {
            return Err(Error::io(self.0.dir.path_of(PROBE))(error));
        }
        let space = self.0.lock.space().map_err(Error::io(self.0.dir.path()))?;
        let volumes = self.0.names.volumes().len() as u64;
        Ok(Stats { total_bytes: space.total, free_bytes: space.free, volumes })
    }

    /// Returns what the shelf is busy with, and whether it can take new data. This
    /// never waits for the disk.
    pub fn load(&self) -> Load {
        // Before the rest: a writer notes its error, and then it ends. One is the
        // shelf's own.
        let writing = Arc::strong_count(&self.0.lock) - 1;
        let free_bytes = self.0.lock.space().map_or(0, |space| space.free);
        Load { free_bytes, writing, full: self.0.health.full(), failing: self.0.health.failing() }
    }

    /// Sets the space that is left on a simulated disk.
    #[cfg(compio_sim)]
    pub fn set_free_bytes(&self, bytes: u64) {
        self.0.lock.set_free_bytes(bytes);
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
    pub(crate) async fn next_id(&self) -> Result<VolumeId, Error> {
        self.0.names.next_id(&self.0.index, &self.0.lock).await
    }

    /// Returns what the shelf knows about its volumes.
    pub(crate) fn names(&self) -> &VolumeNames {
        &self.0.names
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
        // First, as it may be closed right after that
        let is_written = self.0.lock.is_written(id);
        let (cached, path) = self.open_file(id).await?;
        let (len, footer) = Volume::inspect(&cached, self.0.info.uuid, id).await.map_err(Error::io(&path))?;
        if footer.is_none() && is_written {
            return Err(Error::NotClosed { dir: self.0.dir.path().into(), id });
        }
        let file = direct::open(&self.0.volumes, &volume_name(id), OpenOptions::new().read(true)).await?;
        let start = Offset { shelf: self.0.info.id, volume: id, position: 0 };
        RawVolume::open(file, &cached, path, (start, self.0.info.uuid), len, footer).await
    }

    /// Returns which of these closed volumes the disk can't read. The system may still have their
    /// ends in memory, long after the disk has died, so this reads something past that. It only
    /// does so once the disk has had an error, and for `limit` at most. A volume that could not
    /// be read counts as such until it can be, also if its turn doesn't come. One that hangs
    /// says nothing.
    pub async fn volumes_unread(&self, closed: &[VolumeId], limit: Duration) -> BTreeSet<VolumeId> {
        let unread = || self.0.unread.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.0.health.failing() {
            return BTreeSet::new();
        }
        let closed: BTreeSet<_> = closed.iter().copied().collect();
        unread().retain(|id| closed.contains(id));
        let known = unread().clone();
        let others: Vec<_> = closed.difference(&known).copied().collect();
        // Half of the time for each, so that neither keeps the other from its turn
        for mut ids in [known.into_iter().collect(), others] {
            // Each time others are the first, as there may be too many
            let first = Uuid::new_v4().as_u128() % ids.len().max(1) as u128;
            ids.rotate_left(first as usize);
            let check = async |id: &VolumeId| {
                let page = PAGE as u64..PAGE as u64 + 1;
                match async { self.volume_open_raw(*id).await?.read(page).await }.await {
                    Ok(_) => _ = unread().remove(id),
                    Err(Error::Damaged { .. }) => _ = unread().insert(*id),
                    Err(Error::Io { source, .. }) if is_of_the_disk(&source) => _ = unread().insert(*id),
                    // It was deleted meanwhile, or a newer version has written it
                    Err(_) => {}
                }
            };
            let look = pin!(async {
                // Only one read waits for a disk that hangs
                let Some((first, others)) = ids.split_first() else { return };
                check(first).await;
                stream::iter(others).map(check).buffer_unordered(READS).collect::<()>().await;
            });
            select(look, pin!(sleep(limit / 2))).await;
        }
        unread().clone()
    }

    /// Returns the ids of all volumes, sorted, without those in the trash. This never
    /// waits for the disk, unlike [`volume_list`](Self::volume_list), which looks into each
    /// file.
    pub fn volume_ids(&self) -> Vec<VolumeId> {
        self.0.names.volumes()
    }

    /// Returns all volumes, sorted by their id, without those in the trash.
    ///
    /// # Errors
    ///
    /// When the file system fails.
    pub async fn volume_list(&self) -> Result<Vec<VolumeInfo>, Error> {
        let ids = self.volume_ids();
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
    /// If the future is dropped, it goes on all the same. After an error or a crash, call it
    /// again: a volume that is in the trash already is fine.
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
        let shelf = self.clone();
        let delete = async move {
            let (volumes, trash, name) = (&shelf.0.volumes, &shelf.0.trash, volume_name(id));
            let moved = async {
                match volumes.rename(&name, trash, &name).await {
                    // After a crash the file may have both names, and then the move does
                    // nothing
                    Ok(()) => volumes.remove_file(&name).await?,
                    Err(error) if error.is_not_found() => {
                        if !trash.has(&name).await? {
                            return Err(Error::NoVolume { dir: shelf.0.dir.path().into(), id });
                        }
                    }
                    Err(error) => return Err(error),
                }
                shelf.0.names.trashed(id);
                // The new name first: a crash must not leave the file without one
                trash.sync().await?;
                volumes.sync().await
            };
            moved.await.inspect_err(|error| shelf.note(error))
        };
        go_on(delete).await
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
        // Its highest number stays, as it keeps the number from being used again
        let ids = self.0.names.trash();
        let from_later = || self.0.from_later.lock().unwrap_or_else(PoisonError::into_inner);
        from_later().retain(|id, _| ids.contains(id));
        for id in ids {
            let Some(changed) = trash.changed(&volume_name(id)).await? else { continue };
            // If the clock was ahead when it was moved, that time may be years away
            let age = changed
                .elapsed()
                .unwrap_or_else(|_| from_later().entry(id).or_insert_with(Instant::now).elapsed());
            if age >= min_age {
                old.push(id);
            }
        }
        // Often only that one is old, and then nothing has to be written
        if old.is_empty() {
            return Ok(0);
        }
        // A crash must not take away the name of the highest
        volumes.sync().await?;
        trash.sync().await?;
        for id in &old {
            trash.remove_file(&volume_name(*id)).await.inspect_err(|error| self.note(error))?;
            self.0.names.removed(*id);
        }
        Ok(old.len())
    }

    /// Returns what a volume is like now.
    ///
    /// # Errors
    ///
    /// When the shelf has no such volume, or it can't be read.
    pub async fn volume_info(&self, id: VolumeId) -> Result<VolumeInfo, Error> {
        // First, as it may be closed right after that, and would count as left without an end
        let is_written = self.0.lock.is_written(id);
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
        Ok(VolumeInfo { id, len, closed, in_use: !closed && is_written, closed_ms, kind })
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

/// Does something that must not stop halfway, also if nobody waits for it any more. Otherwise the
/// disk may have done it, and the shelf wouldn't know.
pub(crate) async fn go_on<T: 'static>(
    work: impl Future<Output = Result<T, Error>> + 'static,
) -> Result<T, Error> {
    let (answer, answered) = oneshot::channel();
    compio::runtime::spawn(async move { _ = answer.send(work.await) }).detach();
    answered.await.expect("nobody cancels it")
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
        let (shelf, lock) = (&self.shelf, self.lock.clone());
        let create = async {
            let id = shelf.next_id().await?;
            let volumes = shelf.volumes();
            // Under its final name, a file is always whole
            let name = volume_name(id);
            let new_name = name.clone() + NEW;
            let header = VolumeHeader { shelf: shelf.0.info.uuid, id, created_ms: now_ms() };
            let created = async {
                let health = shelf.0.health.clone();
                let mut options = OpenOptions::new();
                options.read(true).write(true).create_new(true);
                let file = volumes.open_file(&new_name, &options).await?;
                let path = volumes.path_of(&name);
                let volume = Volume::create(file, path, shelf.0.info.id, header, lock, health).await?;
                // Not a rename, which would replace a volume that is there
                volumes.hard_link(&new_name, &name).await?;
                shelf.0.names.created(id);
                volumes.remove_file(&new_name).await?;
                Ok(volume)
            };
            let volume = match created.await {
                Ok(volume) => volume,
                Err(error) => {
                    // If this fails too, the next open does it
                    if volumes.remove_file(&new_name).await.is_ok() {
                        shelf.0.names.finished(id);
                    }
                    return Err(error);
                }
            };
            shelf.0.names.finished(id);
            volumes.sync().await?;
            Ok(volume)
        };
        let volume = create.await;
        volume.inspect_err(|error| self.shelf.note(error))
    }

    /// Starts a volume with chunks that is written from its start to its end, past the
    /// page cache of the system.
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn data_writer(self) -> Result<DataWriter, Error> {
        DataWriter::create(self.shelf, self.lock).await
    }

    /// Starts a volume with parity, past the page cache of the system.
    ///
    /// # Errors
    ///
    /// When the file can't be created.
    pub async fn parity_writer(self) -> Result<ParityWriter, Error> {
        ParityWriter::create(self.shelf, self.lock).await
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
    for name in [VOLUMES, TRASH, INDEX, LOST_AND_FOUND] {
        own += u64::from(dir.has(name).await?);
    }
    if directories > own {
        return Err(Error::NotAShelf { dir: dir.path().into(), found: "other directories".into() });
    }
    Ok(false)
}

/// Returns the UUID of a directory that has one of its own.
async fn own_uuid(dir: &Directory) -> Result<Option<Uuid>, Error> {
    match dir.read(UUID).await {
        Err(error) if error.is_not_found() => {}
        content => {
            let content = content?;
            let uuid = str::from_utf8(&content).ok().and_then(|text| Uuid::parse_str(text.trim_end()).ok());
            let invalid = || Error::Invalid { path: dir.path_of(UUID), reason: "it is not a UUID" };
            return uuid.map(Some).ok_or_else(invalid);
        }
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

pub(crate) fn volume_name(id: VolumeId) -> String {
    format!("{id}.vol")
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/shelf.rs"]
mod tests;

#[cfg(all(test, compio_sim))]
#[path = "tests/shelf_sim.rs"]
mod sim_tests;
