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

use compio::buf::BufResult;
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
        let dir = Dir::open(&path).await.map_err(Error::io(&path))?;
        #[cfg(not(compio_sim))]
        return Ok(Self { fd: dir.as_fd().try_clone_to_owned().map_err(Error::io(&path))?, path });
        #[cfg(compio_sim)]
        Ok(Self { dir, path })
    }

    /// Returns the path of what is called `name` in it, for messages.
    pub(crate) fn path_of(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// Returns it for use on this thread.
    #[cfg(not(compio_sim))]
    #[allow(unsafe_code)]
    fn dir(&self) -> io::Result<Dir> {
        let fd = self.fd.try_clone()?;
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
        let names = list(&self.path).await;
        #[cfg(not(compio_sim))]
        let names = match self.fd.try_clone() {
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

    /// Gives a file a second name, which must be free.
    pub(crate) async fn hard_link(&self, name: &str, new: &str) -> Result<(), Error> {
        let linked = async {
            let dir = self.dir()?;
            dir.hard_link(name, &dir, new).await
        };
        linked.await.map_err(Error::io(self.path_of(new)))
    }

    /// Moves a file to another directory, where it replaces one of the same name.
    pub(crate) async fn move_file(&self, name: &str, to: &Self) -> Result<(), Error> {
        let moved = async { self.dir()?.rename(name, &to.dir()?, name).await };
        moved.await.map_err(Error::io(self.path_of(name)))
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

    /// Removes a file, unless it is gone already.
    pub(crate) async fn remove_file(&self, name: &str) -> Result<(), Error> {
        let removed = async { self.dir()?.remove_file(name).await };
        match removed.await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                Err(Error::io(self.path_of(name))(error))
            }
            _ => Ok(()),
        }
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

/// The names of the entries of `dir`.
///
/// compio can only list a directory under compio-sim.
pub(crate) async fn list(dir: &Path) -> io::Result<Vec<String>> {
    #[cfg(compio_sim)]
    let names = compio::fs::read_dir(dir).await?.map(|entry| entry.file_name()).collect::<Vec<_>>();
    #[cfg(not(compio_sim))]
    let names = {
        let dir = dir.to_path_buf();
        let read = move || {
            let entries = std::fs::read_dir(dir)?;
            entries.map(|entry| Ok(entry?.file_name())).collect::<io::Result<Vec<_>>>()
        };
        blocking::run(read).await?
    };
    Ok(names.into_iter().map(|name| name.to_string_lossy().into_owned()).collect())
}

/// Creates `dir` unless it exists. Its parent must exist.
pub(crate) async fn create(dir: &Path) -> io::Result<()> {
    match compio::fs::create_dir(dir).await {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

/// Removes a file, unless it is gone already.
pub(crate) async fn remove_file(path: &Path) -> io::Result<()> {
    match compio::fs::remove_file(path).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Makes the names in `dir` durable.
pub(crate) async fn sync(dir: &Path) -> io::Result<()> {
    let file = File::open(dir).await?;
    file.sync_all().await?;
    file.close().await
}

/// Creates a file with `content`, which is durable when this returns, unlike
/// its name.
pub(crate) async fn create_file(path: &Path, content: Vec<u8>) -> io::Result<File> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path).await?;
    let BufResult(result, _) = file.write_all_at(content, 0).await;
    result?;
    file.sync_all().await?;
    Ok(file)
}

/// Creates a small file, writes it to disk, and removes it again. Returns how the
/// first two went, and the last one.
///
/// So the disk has to work, and there must be room for one more file. It doesn't
/// matter if others do the same at once, or if a crash left the file.
pub(crate) async fn probe(path: &Path) -> [io::Result<()>; 2] {
    let written = write_probe(path).await;
    // Also after an error: the next one must need a new file again
    [written, remove_file(path).await]
}

async fn write_probe(path: &Path) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(path).await?;
    // Some file systems keep less than this next to the name of the file
    file.write_all_at(vec![0; PAGE], 0).await.0?;
    file.sync_all().await?;
    file.close().await
}
