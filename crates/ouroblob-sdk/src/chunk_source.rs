use std::rc::Rc;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Error;
use ouroblob_catalog::PartRef;
use ouroblob_catalog::Read;
use ouroblob_types::Uuid;

/// The record that lists a chunk.
#[derive(Clone, Debug)]
pub(crate) enum ChunkSource {
    /// An object that isn't from an upload.
    Object {
        bucket: Rc<str>,
        name: Rc<str>,
        /// Tells it from one that has replaced it.
        id: Uuid,
    },
    /// A part of an object.
    Part { upload: Uuid, part: PartRef },
}

impl ChunkSource {
    /// Reads the chunks that it has now, or nothing if it is gone.
    pub(crate) async fn chunks<C: Catalog>(
        &self,
        catalog: &C,
        read: Read,
    ) -> Result<Option<Vec<Chunk>>, Error> {
        match self {
            Self::Object { bucket, name, id } => {
                let object = catalog.object_get(bucket, name, read).await?;
                Ok(object.filter(|object| object.id == *id).and_then(|object| match object.contents {
                    Contents::Chunks(chunks) => Some(chunks),
                    Contents::Parts { .. } => None,
                }))
            }
            Self::Part { upload, part } => {
                Ok(catalog.part_get(*upload, part, read).await?.map(|record| record.part.chunks))
            }
        }
    }
}
