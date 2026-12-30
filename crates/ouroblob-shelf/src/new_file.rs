use std::path::PathBuf;
use std::sync::Arc;

use compio::fs::File;
use compio::fs::OpenOptions;
use compio::runtime::Runtime;
use ouroblob_types::VolumeId;

use crate::direct;
use crate::error::Error;
use crate::lock::Lock;
use crate::shelf::NEW;
use crate::shelf::Shelf;
use crate::shelf::volume_name;

/// The file of a volume that is there only once all of it is written. Until then
/// it has a name of its own, and it is removed when this is dropped.
#[derive(Debug)]
pub(crate) struct NewFile {
    file: File,
    id: VolumeId,
    shelf: Shelf,
    /// Keeps the shelf locked, and tells it that the volume is written to.
    _lock: Arc<Lock>,
    is_done: bool,
}

impl NewFile {
    pub(crate) async fn create(shelf: Shelf, lock: Arc<Lock>) -> Result<Self, Error> {
        let id = shelf.next_id().await?;
        let name = volume_name(id) + NEW;
        let mut options = OpenOptions::new();
        // Whoever can't open it past the cache may have created it all the same. Nobody
        // else has the id.
        options.write(true).create(true).truncate(true);
        let file = direct::open(shelf.volumes(), &name, &options).await?;
        Ok(Self { file, id, shelf, _lock: lock, is_done: false })
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn id(&self) -> VolumeId {
        self.id
    }

    pub(crate) fn shelf(&self) -> &Shelf {
        &self.shelf
    }

    /// Returns the path that it will have, for messages.
    pub(crate) fn path(&self) -> PathBuf {
        self.shelf.volumes().path_of(&volume_name(self.id))
    }

    /// Gives the file its final name. It must be whole, and on disk.
    pub(crate) async fn finish(&mut self) -> Result<(), Error> {
        let (volumes, name) = (self.shelf.volumes(), volume_name(self.id));
        let new_name = name.clone() + NEW;
        // Not a rename, which would replace a volume that is there
        volumes.hard_link(&new_name, &name).await?;
        self.shelf.names().created(self.id);
        volumes.remove_file(&new_name).await?;
        self.shelf.names().finished(self.id);
        self.is_done = true;
        volumes.sync().await
    }
}

impl Drop for NewFile {
    fn drop(&mut self) {
        if self.is_done {
            return;
        }
        let (shelf, id) = (self.shelf.clone(), self.id);
        // If this fails, or there is no runtime any more, the next open of the shelf does it
        let remove = async move {
            if shelf.volumes().remove_file(&(volume_name(id) + NEW)).await.is_ok() {
                shelf.names().finished(id);
            }
        };
        let _ = Runtime::try_with_current(|runtime| runtime.spawn(remove).detach());
    }
}
