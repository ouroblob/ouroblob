use std::io;
#[cfg(not(compio_sim))]
use std::os::fd::AsFd;
#[cfg(not(compio_sim))]
use std::os::fd::FromRawFd;
#[cfg(not(compio_sim))]
use std::os::fd::IntoRawFd;
#[cfg(not(compio_sim))]
use std::os::fd::OwnedFd;
use std::path::Path;
use std::path::PathBuf;
#[cfg(not(compio_sim))]
use std::time::Duration;
use std::time::SystemTime;

use compio::fs::Dir;
use compio::fs::File;
use compio::fs::OpenOptions;
use compio::io::AsyncWriteAtExt;

#[cfg(not(compio_sim))]
use crate::blocking;
use crate::error::Error;
use crate::format::PAGE;

/// An open directory. All in it is reached through it, and not by its path, where
/// another one may be mounted later.
#[derive(Debug)]
pub(crate) struct Directory {
    /// Not a [`Dir`], which can't go to another thread.
    #[cfg(not(compio_sim))]
    fd: OwnedFd,
    /// A simulation has a single thread.
    #[cfg(compio_sim)]
    dir: Dir,
    /// Only for messages.
    path: PathBuf,
}

impl Directory {
    pub(crate) async fn open(path: impl Into<PathBuf>) -> Result<Self, Error> {
        let path = path.into();
        Self::new(Dir::open(&path).await, path)
    }

    fn new(opened: io::Result<Dir>, path: PathBuf) -> Result<Self, Error> {
        let dir = opened.map_err(Error::io(&path))?;
        #[cfg(not(compio_sim))]
        return Ok(Self { fd: dir.as_fd().try_clone_to_owned().map_err(Error::io(&path))?, path });
        #[cfg(compio_sim)]
        Ok(Self { dir, path })
    }

    /// Opens a directory in it, or the one above it if the `name` is `..`.
    pub(crate) async fn open_dir(&self, name: &str) -> Result<Self, Error> {
        let path = self.path_of(name);
        let opened = async { self.dir()?.open_dir(name).await };
        Self::new(opened.await, path)
    }

    /// Creates a directory in it, unless it exists.
    pub(crate) async fn create_dir(&self, name: &str) -> Result<(), Error> {
        let created = async { self.dir()?.create_dir(name).await };
        match created.await {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                Err(Error::io(self.path_of(name))(error))
            }
            _ => Ok(()),
        }
    }

    /// Removes an empty directory in it, unless there is none.
    pub(crate) async fn remove_dir(&self, name: &str) -> Result<(), Error> {
        let removed = async { self.dir()?.remove_dir(name).await };
        match removed.await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                Err(Error::io(self.path_of(name))(error))
            }
            _ => Ok(()),
        }
    }

    /// Returns how many directories it has, or nothing if its file system doesn't count them.
    pub(crate) async fn count_directories(&self) -> Result<Option<u64>, Error> {
        #[cfg(not(compio_sim))]
        let count = async {
            use std::os::unix::fs::MetadataExt;

            // Each has a link to it, and there are two more
            Ok(self.dir()?.dir_metadata().await?.nlink().checked_sub(2))
        };
        #[cfg(compio_sim)]
        let count = async {
            let entries = compio::fs::read_dir(&self.path).await?;
            Ok(Some(entries.filter(|entry| entry.file_type().is_dir()).count() as u64))
        };
        count.await.map_err(Error::io(&self.path))
    }

    /// Returns its path, for messages.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the path of what is called `name` in it, for messages.
    pub(crate) fn path_of(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// Returns a descriptor of it that may go to another thread.
    #[cfg(not(compio_sim))]
    pub(crate) fn descriptor(&self) -> io::Result<OwnedFd> {
        self.fd.try_clone()
    }

    /// Returns it for use on this thread.
    #[cfg(not(compio_sim))]
    #[allow(unsafe_code)]
    fn dir(&self) -> io::Result<Dir> {
        let fd = self.descriptor()?;
        // SAFETY: the descriptor is a new one, and nobody else owns it
        Ok(unsafe { Dir::from_raw_fd(fd.into_raw_fd()) })
    }

    #[cfg(compio_sim)]
    fn dir(&self) -> io::Result<Dir> {
        Ok(self.dir.clone())
    }

    /// The names in it.
    pub(crate) async fn list(&self) -> Result<Vec<String>, Error> {
        #[cfg(compio_sim)]
        let names = compio::fs::read_dir(&self.path)
            .await
            .map(|entries| entries.map(|entry| entry.file_name().to_string_lossy().into_owned()).collect());
        #[cfg(not(compio_sim))]
        let names = match self.descriptor() {
            Ok(fd) => blocking::run(move || read_names(&fd)).await,
            Err(error) => Err(error),
        };
        names.map_err(Error::io(&self.path))
    }

    /// Opens a file in it.
    pub(crate) async fn open_file(&self, name: &str, options: &OpenOptions) -> Result<File, Error> {
        let opened = async { self.dir()?.open_file_with(name, options).await };
        opened.await.map_err(Error::io(self.path_of(name)))
    }

    /// Creates a file with `content`, which is durable when this returns, unlike
    /// its name.
    pub(crate) async fn create_file(&self, name: &str, content: Vec<u8>) -> Result<(), Error> {
        let mut file = self.open_file(name, OpenOptions::new().write(true).create_new(true)).await?;
        let written = async {
            file.write_all_at(content, 0).await.0?;
            file.sync_all().await
        };
        written.await.map_err(Error::io(self.path_of(name)))
    }

    /// Reads all of a file.
    pub(crate) async fn read(&self, name: &str) -> Result<Vec<u8>, Error> {
        let read = async { self.dir()?.read(name).await };
        read.await.map_err(Error::io(self.path_of(name)))
    }

    /// Gives a file a second name, which must be free.
    pub(crate) async fn hard_link(&self, name: &str, new: &str) -> Result<(), Error> {
        let linked = async {
            let dir = self.dir()?;
            dir.hard_link(name, &dir, new).await
        };
        linked.await.map_err(Error::io(self.path_of(new)))
    }

    /// Moves a file to the name `new` in the directory `to`, where it replaces one
    /// that is there.
    pub(crate) async fn rename(&self, name: &str, to: &Self, new: &str) -> Result<(), Error> {
        let renamed = async { self.dir()?.rename(name, &to.dir()?, new).await };
        renamed.await.map_err(Error::io(self.path_of(name)))
    }

    /// Whether it has something called `name`.
    pub(crate) async fn has(&self, name: &str) -> Result<bool, Error> {
        let found = async { self.dir()?.metadata(name).await };
        match found.await {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(Error::io(self.path_of(name))(error)),
        }
    }

    /// Returns when a file was last written to or moved, or nothing if it is gone.
    pub(crate) async fn changed(&self, name: &str) -> Result<Option<SystemTime>, Error> {
        #[cfg(not(compio_sim))]
        let changed = async {
            let mut options = OpenOptions::new();
            let file = self.dir()?.open_file_with(name, options.read(true)).await?;
            changed(&file)
        }
        .await;
        // A simulated disk doesn't know when it was moved
        #[cfg(compio_sim)]
        let changed = async { self.dir()?.metadata(name).await?.modified() }.await;
        match changed {
            Ok(changed) => Ok(Some(changed)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::io(self.path_of(name))(error)),
        }
    }

    /// Removes a file, unless it is gone already.
    pub(crate) async fn remove_file(&self, name: &str) -> Result<(), Error> {
        self.remove(name).await.map_err(Error::io(self.path_of(name)))
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        match self.dir()?.remove_file(name).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }

    /// Creates a small file, writes it to disk, and removes it again. Returns how the
    /// first two went, and the last one.
    ///
    /// So the disk has to work, and there must be room for one more file. It doesn't
    /// matter if others do the same at once, or if a crash left the file.
    pub(crate) async fn probe(&self, name: &str) -> [io::Result<()>; 2] {
        let written = async { write_probe(&self.dir()?, name).await };
        // Also after an error: the next one must need a new file again
        [written.await, self.remove(name).await]
    }

    /// Puts all of its file system on disk, also what other processes have written.
    #[cfg(not(compio_sim))]
    pub(crate) async fn sync_file_system(&self, _files: &[String]) -> io::Result<()> {
        let fd = self.descriptor()?;
        blocking::run(move || Ok(rustix::fs::syncfs(&fd)?)).await
    }

    /// Puts these files in it on disk: a simulated disk can't do that for all it has.
    #[cfg(compio_sim)]
    pub(crate) async fn sync_file_system(&self, files: &[String]) -> io::Result<()> {
        for name in files {
            self.dir()?.open_file(name).await?.sync_all().await?;
        }
        Ok(())
    }

    /// Makes the names in it durable.
    pub(crate) async fn sync(&self) -> Result<(), Error> {
        let synced = async {
            let file = self.dir()?.open_file(".").await?;
            file.sync_all().await?;
            file.close().await
        };
        synced.await.map_err(Error::io(&self.path))
    }
}

/// Returns when an open file was last written to or moved, which compio can't tell. Its
/// inode is in memory, so this doesn't wait for the disk.
#[cfg(not(compio_sim))]
fn changed(file: &File) -> io::Result<SystemTime> {
    let stat = rustix::fs::fstat(file)?;
    let seconds = u64::try_from(stat.st_ctime).unwrap_or_default();
    Ok(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds))
}

/// Lists an open directory.
#[cfg(not(compio_sim))]
fn read_names(dir: &OwnedFd) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in rustix::fs::Dir::read_from(dir)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name != "." && name != ".." {
            names.push(name);
        }
    }
    Ok(names)
}

/// Creates a small file, and writes it to disk.
async fn write_probe(dir: &Dir, name: &str) -> io::Result<()> {
    let mut options = OpenOptions::new();
    let mut file = dir.open_file_with(name, options.write(true).create(true).truncate(true)).await?;
    // Some file systems keep less than this next to the name of the file
    file.write_all_at(vec![0; PAGE], 0).await.0?;
    file.sync_all().await?;
    file.close().await
}
