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
    /// Whether something is mounted exactly there, if the kernel can tell.
    pub(crate) mount_point: Option<bool>,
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

/// Finds out about the file system of `dir`. If the directory has a UUID of its
/// `own`, that one counts.
#[cfg(not(compio_sim))]
pub(crate) async fn probe(dir: &Path, own: Option<Uuid>) -> Result<Found, Error> {
    let found = match own {
        Some(uuid) => ouroblob_shelf::FileSystem::with_uuid(dir, uuid).await?,
        None => ouroblob_shelf::FileSystem::of(dir).await?,
    };
    Ok(Found {
        uuid: found.uuid,
        mount_point: found.mount_point,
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
/// file next to the directory, `/disk1.uuid` for `/disk1`: the UUID or `none`, `ssd` or `hdd`,
/// and `false` if nothing is mounted there. What is left out is as if it were an SSD
/// that is mounted, and nobody knows what other words mean.
///
/// Without that file, there is no disk either.
#[cfg(compio_sim)]
pub(crate) async fn probe(dir: &Path, own: Option<Uuid>) -> Result<Found, Error> {
    compio::fs::metadata(dir).await.map_err(|source| Error::Io { path: dir.into(), source })?;
    let told = match tell(dir).await {
        Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
            return Err(Error::NoUuid { dir: dir.into(), mount_point: Some(false), source });
        }
        told => told?,
    };
    let mut words = told.split_whitespace();
    let uuid = own.map(|uuid| uuid.to_string());
    let uuid = uuid.as_deref().or(words.next()).unwrap_or_default();
    let mount_point = words.nth(1).map_or(Some(true), |word| word.parse().ok());
    if uuid == "none" {
        let source = io::ErrorKind::Unsupported.into();
        return Err(Error::NoUuid { dir: dir.into(), mount_point, source });
    }
    Ok(Found {
        uuid: Uuid::parse_str(uuid)
            .map_err(|error| Error::Io { path: dir.into(), source: io::Error::other(error) })?,
        mount_point,
        capacity_bytes: 1 << 40,
        filesystem: "sim".to_owned(),
        device: String::new(),
        serial: String::new(),
    })
}

#[cfg(compio_sim)]
pub(crate) async fn disk_kind(dir: &Path) -> Result<Disk, Error> {
    match tell(dir).await?.split_whitespace().nth(1) {
        None | Some("ssd") => Ok(Disk::Ssd),
        Some("hdd") => Ok(Disk::Hdd),
        Some(kind) => Err(Error::UnknownDisk { dir: dir.into(), source: io::Error::other(kind) }),
    }
}

#[cfg(compio_sim)]
async fn tell(dir: &Path) -> Result<String, Error> {
    let path = dir.with_extension("uuid");
    let text = compio::fs::read(&path).await.map_err(|source| Error::Io { path, source })?;
    Ok(String::from_utf8_lossy(&text).into_owned())
}
