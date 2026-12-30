use std::path::Path;

use ouroblob_meta::NewShelf;
use ouroblob_types::Disk;

/// Finds out what the cluster wants to know about the disk of `dir`.
#[cfg(not(compio_sim))]
pub(crate) async fn probe(dir: &Path, disk: Disk, zone: &str) -> Result<NewShelf, ouroblob_shelf::Error> {
    let found = ouroblob_shelf::FileSystem::of(dir).await?;
    Ok(NewShelf {
        uuid: found.uuid,
        disk,
        zone: zone.to_owned(),
        capacity_bytes: found.capacity_bytes,
        filesystem: found.kind,
        device: found.device,
        serial: found.serial,
    })
}

/// A simulated file system has no UUID, so the test writes one to a file next to
/// the directory: `/disk1.uuid` for `/disk1`. A second word tells the kind of disk.
#[cfg(compio_sim)]
pub(crate) async fn probe(dir: &Path, disk: Disk, zone: &str) -> Result<NewShelf, ouroblob_shelf::Error> {
    let path = dir.with_extension("uuid");
    let io = |source| ouroblob_shelf::Error::Io { path: path.clone(), source };
    let text = compio::fs::read(&path).await.map_err(io)?;
    let uuid = text.split(|byte| *byte == b' ').next().unwrap_or_default();
    let uuid =
        ouroblob_types::Uuid::try_parse_ascii(uuid).map_err(|error| io(std::io::Error::other(error)))?;
    Ok(NewShelf {
        uuid,
        disk,
        zone: zone.to_owned(),
        capacity_bytes: 1 << 40,
        filesystem: "sim".to_owned(),
        device: String::new(),
        serial: String::new(),
    })
}
