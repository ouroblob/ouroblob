#[cfg(not(compio_sim))]
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::path::PathBuf;

#[cfg(not(compio_sim))]
use futures_util::future::join_all;
use ouroblob_shelf::Directory;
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

/// The paths of the disks in `dir`: of all that is mounted there, and of the directories
/// `disk1` to `disk99`, also if nothing is mounted. Linux can't list a directory without
/// making a thread wait for the disk.
#[cfg(not(compio_sim))]
pub(crate) async fn list(dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let mounted = ouroblob_shelf::FileSystem::mounted_in(dir).await?;
    let mut found: BTreeSet<_> = mounted.into_iter().map(|name| dir.join(name)).collect();
    // Never looks at one that is mounted, as its disk may hang
    let others = (1..=99).map(|number| dir.join(format!("disk{number}")));
    let others: Vec<_> = others.filter(|path| !found.contains(path)).collect();
    let looked_at = join_all(others.iter().map(compio::fs::metadata)).await;
    for (path, metadata) in others.into_iter().zip(looked_at) {
        match metadata {
            Ok(_) => _ = found.insert(path),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(source) => return Err(Error::Io { path, source }),
        }
    }
    Ok(found.into_iter().collect())
}

/// The paths of all that is in `dir`.
#[cfg(compio_sim)]
pub(crate) async fn list(dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let entries = compio::fs::read_dir(dir).await.map_err(|source| Error::Io { path: dir.into(), source })?;
    Ok(entries.map(|entry| entry.path()).collect())
}

/// Finds out about the file system of `dir`. If the directory has a UUID of its
/// `own`, that one counts.
#[cfg(not(compio_sim))]
pub(crate) async fn probe(dir: &Directory, own: Option<Uuid>) -> Result<Found, Error> {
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
pub(crate) async fn disk_kind(dir: &Directory) -> Result<Disk, Error> {
    ouroblob_shelf::FileSystem::disk(dir).await
}

/// A simulated file system tells nothing about itself, so the test writes it to a
/// file next to the directory, `/disk1.uuid` for `/disk1`: the UUID or `none`, `ssd` or `hdd`,
/// and `false` if nothing is mounted there. What is left out is as if it were an SSD
/// that is mounted, and nobody knows what other words mean.
///
/// Without that file, there is no disk either.
#[cfg(compio_sim)]
pub(crate) async fn probe(dir: &Directory, own: Option<Uuid>) -> Result<Found, Error> {
    let (opened, dir) = (dir, dir.path());
    compio::fs::metadata(dir).await.map_err(|source| Error::Io { path: dir.into(), source })?;
    let told = match tell(opened).await {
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
pub(crate) async fn disk_kind(dir: &Directory) -> Result<Disk, Error> {
    match tell(dir).await?.split_whitespace().nth(1) {
        None | Some("ssd") => Ok(Disk::Ssd),
        Some("hdd") => Ok(Disk::Hdd),
        Some(kind) => Err(Error::UnknownDisk { dir: dir.path().into(), source: io::Error::other(kind) }),
    }
}

#[cfg(compio_sim)]
async fn tell(dir: &Directory) -> Result<String, Error> {
    let path = dir.path().with_extension("uuid");
    let text = compio::fs::read(&path).await.map_err(|source| Error::Io { path, source })?;
    Ok(String::from_utf8_lossy(&text).into_owned())
}
