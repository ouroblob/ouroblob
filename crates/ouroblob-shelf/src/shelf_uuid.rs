use ouroblob_types::Uuid;

use crate::directory::Directory;
use crate::error::Error;

/// The name of the file with the UUID of a directory.
pub(crate) const UUID: &str = "shelf.uuid";
pub(crate) const NEW_UUID: &str = "shelf.uuid.new";

/// Returns the UUID in `shelf.uuid`, if there is that file.
pub(crate) async fn read(dir: &Directory) -> Result<Option<Uuid>, Error> {
    let content = match dir.read(UUID).await {
        Err(error) if error.is_not_found() => return Ok(None),
        content => content?,
    };
    let uuid = str::from_utf8(&content).ok().and_then(|text| Uuid::parse_str(text.trim_end()).ok());
    let invalid = || Error::Invalid { path: dir.path_of(UUID), reason: "it is not a UUID" };
    uuid.map(Some).ok_or_else(invalid)
}

/// Writes a new UUID to `shelf.uuid`. It is there for good once the caller syncs
/// the directory. Nobody else may do the same at once.
pub(crate) async fn create(dir: &Directory) -> Result<Uuid, Error> {
    // The directory may be a new one, whose name isn't durable yet
    dir.open_dir("..").await?.sync().await?;
    let uuid = Uuid::new_v4();
    // An earlier process may have died before it was done
    dir.remove_file(NEW_UUID).await?;
    dir.create_file(NEW_UUID, format!("{uuid}\n").into()).await?;
    // Under its final name, the file is always whole
    dir.rename(NEW_UUID, dir, UUID).await?;
    Ok(uuid)
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/shelf_uuid.rs"]
mod tests;
