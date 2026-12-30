use std::io;
use std::path::Path;
use std::sync::Arc;

use ouroblob_types::Disk;
use ouroblob_types::ShelfId;
use ouroblob_types::Uuid;

use crate::directory;
use crate::error::Error;
use crate::shelf_meta::ShelfMeta;

const META: &str = "shelf.meta";
const NEW_META: &str = "shelf.meta.new";
const LOCK: &str = "lock";
const VOLUMES: &str = "volumes";
const TRASH: &str = "trash";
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

/// A directory that holds volumes.
///
/// Open it once and clone it to every thread that uses it: the clones are the
/// same shelf. It is locked until the last one is dropped.
#[derive(Clone, Debug)]
pub struct Shelf(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    info: ShelfInfo,
    _lock: Lock,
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
        let lock = Lock::take(dir)?;
        let meta = if exists || find_meta(dir).await? {
            read_meta(dir, options).await?
        } else {
            create_shelf(dir, options).await?
        };

        Ok(Self(Arc::new(Inner {
            info: ShelfInfo { id: meta.id, uuid: meta.uuid, disk: meta.disk },
            _lock: lock,
        })))
    }

    /// Returns what the shelf is.
    pub fn info(&self) -> &ShelfInfo {
        &self.0.info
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
            LOCK | NEW_META | LOST_AND_FOUND => {}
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

async fn read_meta(dir: &Path, options: ShelfOptions) -> Result<ShelfMeta, Error> {
    let path = dir.join(META);
    let content = compio::fs::read(&path).await.map_err(Error::io(&path))?;
    let meta = ShelfMeta::decode(&content).map_err(|reason| Error::Invalid { path, reason })?;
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

/// Keeps other processes out of a shelf. The system releases it when the
/// process ends. A simulation has a single process, and no lock.
#[derive(Debug)]
struct Lock {
    #[cfg(not(compio_sim))]
    _file: std::fs::File,
}

impl Lock {
    #[cfg(not(compio_sim))]
    fn take(dir: &Path) -> Result<Self, Error> {
        let path = dir.join(LOCK);
        let file = std::fs::File::create(&path).map_err(Error::io(&path))?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::Locked { dir: dir.into() }),
            Err(std::fs::TryLockError::Error(error)) => Err(Error::io(&path)(error)),
        }
    }

    #[cfg(compio_sim)]
    fn take(_dir: &Path) -> Result<Self, Error> {
        Ok(Self {})
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/shelf.rs"]
mod tests;
