use std::io;
use std::path::Path;
use std::path::PathBuf;

#[cfg(not(compio_sim))]
use compio::runtime::ResumeUnwind;
use ouroblob_shelf::Error;
use ouroblob_types::Disk;
use ouroblob_types::Uuid;

/// What a node finds out about the file system of a directory.
#[derive(Clone, Debug)]
pub(crate) struct Found {
    pub(crate) uuid: Uuid,
    pub(crate) capacity_bytes: u64,
    /// For people, as in `NewShelf`.
    pub(crate) filesystem: String,
    pub(crate) device: String,
    pub(crate) serial: String,
}

/// The paths of all that is in `dir`, without looking at any of it: one may be
/// where a disk is that hangs.
#[cfg(not(compio_sim))]
pub(crate) async fn list(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let dir = dir.to_path_buf();
    let list = move || std::fs::read_dir(dir)?.map(|entry| Ok(entry?.path())).collect();
    compio::runtime::spawn_blocking(list).await.resume_unwind().expect("nobody cancels it")
}

/// The paths of all that is in `dir`.
#[cfg(compio_sim)]
pub(crate) async fn list(dir: &Path) -> io::Result<Vec<PathBuf>> {
    Ok(compio::fs::read_dir(dir).await?.map(|entry| entry.path()).collect())
}

/// Finds out about the file system of `dir`.
#[cfg(not(compio_sim))]
pub(crate) async fn probe(dir: &Path) -> Result<Found, Error> {
    let found = ouroblob_shelf::FileSystem::of(dir).await?;
    Ok(Found {
        uuid: found.uuid,
        capacity_bytes: found.capacity_bytes,
        filesystem: found.kind,
        device: found.device,
        serial: found.serial,
    })
}

/// Finds out whether `dir` is on an SSD or a hard disk.
#[cfg(not(compio_sim))]
pub(crate) async fn disk_kind(dir: &Path) -> Result<Disk, Error> {
    ouroblob_shelf::FileSystem::disk(dir).await
}

/// A simulated file system tells nothing about itself, so the test writes it to a
/// file next to the directory, `/disk1.uuid` for `/disk1`: see [`tell`].
#[cfg(compio_sim)]
pub(crate) async fn probe(dir: &Path) -> Result<Found, Error> {
    let told = tell(dir).await?;
    let uuid = told.split_whitespace().next().unwrap_or_default();
    let uuid = Uuid::parse_str(uuid)
        .map_err(|error| Error::Io { path: dir.into(), source: io::Error::other(error) })?;
    Ok(Found {
        uuid,
        capacity_bytes: 1 << 40,
        filesystem: "sim".to_owned(),
        device: String::new(),
        serial: String::new(),
    })
}

/// An SSD, unless the test says something else.
#[cfg(compio_sim)]
pub(crate) async fn disk_kind(dir: &Path) -> Result<Disk, Error> {
    match tell(dir).await?.split_whitespace().nth(1) {
        None => Ok(Disk::Ssd),
        Some("hdd") => Ok(Disk::Hdd),
        Some(kind) => Err(Error::UnknownDisk { dir: dir.into(), source: io::Error::other(kind) }),
    }
}

/// Returns the UUID, and a second word if the disk isn't an SSD: `hdd`, or
/// another one if nobody knows its kind.
#[cfg(compio_sim)]
async fn tell(dir: &Path) -> Result<String, Error> {
    let path = dir.with_extension("uuid");
    let text = compio::fs::read(&path).await.map_err(|source| Error::Io { path, source })?;
    Ok(String::from_utf8_lossy(&text).into_owned())
}
