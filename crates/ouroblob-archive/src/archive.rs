use std::cell::RefCell;
use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;

use bytes::Bytes;
use futures_util::future::try_join;
use ouroblob_shelf::ChunkRange;
use ouroblob_types::Offset;
use ouroblob_types::Uuid;
use ouroblob_types::VolumeId;

use crate::Bucket;
use crate::Error;

/// With less than this between them, two parts of a chunk are read at once.
const GAP: u64 = 256 << 10;
/// Of how many chunks it remembers the heads. Large ones are read in several parts.
const HEADS: usize = 256;
/// The most that is read of what the owner has written.
const MARK: u64 = 100;

/// A shelf whose volumes are objects in a bucket, with the same bytes as on a disk. Clones
/// share the connections.
#[derive(Clone, Debug)]
pub struct Archive {
    bucket: Bucket,
    uuid: Uuid,
    /// What the names of all its objects start with.
    prefix: String,
    /// What comes before the data of chunks that were read a moment ago.
    heads: Rc<RefCell<VecDeque<(Offset, Bytes)>>>,
}

impl Archive {
    /// Finds the archive with this id. Its objects are in the bucket, and their names start
    /// with `prefix`.
    pub fn new(bucket: Bucket, prefix: &str, uuid: Uuid) -> Self {
        Self { bucket, uuid, prefix: format!("{prefix}{uuid}/"), heads: Rc::default() }
    }

    /// Returns the name of the object that is a volume.
    pub fn volume_name(&self, volume: VolumeId) -> String {
        format!("{}{:020}", self.prefix, volume.get())
    }

    /// Returns what the names of all its objects start with, and those of no other archive.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Returns which volume an object with this name is, if it is one.
    pub fn parse_volume(&self, name: &str) -> Option<VolumeId> {
        let volume = VolumeId::new(name.strip_prefix(&self.prefix)?.parse().ok()?);
        (self.volume_name(volume) == name).then_some(volume)
    }

    /// Returns what the last one who has taken over the archive has written there, if anybody
    /// has.
    ///
    /// # Errors
    ///
    /// When it can't be read. It may be there all the same.
    pub async fn mark_read(&self) -> Result<Option<Uuid>, Error> {
        let name = self.mark_name();
        let text = match self.bucket.read(&name, 0..MARK).await {
            Err(Error::NotFound(_)) => return Ok(None),
            text => text?,
        };
        let mark = str::from_utf8(&text).ok().and_then(|text| text.trim().parse().ok());
        mark.map(Some).ok_or(Error::Damaged(name))
    }

    /// Takes over the archive, by writing this there.
    ///
    /// # Errors
    ///
    /// When it can't be written. It may be there all the same, also later.
    pub async fn mark_write(&self, mark: Uuid) -> Result<(), Error> {
        self.bucket.write(&self.mark_name(), format!("{mark}\n").into()).await
    }

    /// Whether a cluster has said that it only reads the archive since another one has taken it
    /// over. Until somebody deletes that by hand, nothing else there may be deleted.
    ///
    /// # Errors
    ///
    /// When nobody can tell.
    pub async fn is_shared(&self) -> Result<bool, Error> {
        // It is hardly ever there. A list says so at once, and never because of another 404
        Ok(!self.bucket.list(&self.shared_name(), "").await?.objects.is_empty())
    }

    /// Says that there is a cluster that only reads the archive.
    ///
    /// # Errors
    ///
    /// When it can't be written. It may be there all the same, also later.
    pub async fn share(&self) -> Result<(), Error> {
        let text = "Another cluster needs what is here: see skills/archive before you delete this.\n";
        self.bucket.write(&self.shared_name(), text.into()).await
    }

    fn shared_name(&self) -> String {
        format!("{}shared", self.prefix)
    }

    fn mark_name(&self) -> String {
        format!("{}owner", self.prefix)
    }

    /// Reads a range of the data of a chunk, which has so many bytes in all and this CRC32C.
    /// It reads and checks little more than the range.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`] when the volume isn't there now.
    /// - [`Error::Damaged`] when the chunk is not as it was written, or is another one.
    /// - What else a [`Bucket`] says.
    pub async fn chunk_read(
        &self,
        offset: Offset,
        length: u64,
        crc32c: u32,
        range: Range<u64>,
    ) -> Result<Bytes, Error> {
        let damaged = |reason: String| Error::Damaged(format!("{offset}: {reason}"));
        let name = self.volume_name(offset.volume);
        let end = offset.position.checked_add(ouroblob_shelf::Chunk::max_size(length));
        let part = ChunkRange::new(length, range).filter(|_| end.is_some());
        let part = part.ok_or_else(|| damaged("no chunk can have that".to_owned()))?;
        let read = async |range: Range<u64>| {
            self.bucket.read(&name, offset.position + range.start..offset.position + range.end).await
        };
        let (head, data) = (part.head(), part.data());
        let mut is_again = false;
        loop {
            let known =
                self.heads.borrow().iter().find(|(of, _)| *of == offset).map(|(_, head)| head.clone());
            let (head, data) = match known {
                // It may be wrong
                Some(known) if !is_again => (known, read(data.clone()).await?),
                _ if data.start - head.end < GAP => {
                    let all = read(head.start..data.end).await?;
                    let at = |end: u64| all.len().min(end as usize);
                    // By its full name, as compio adds a method that hides it
                    (Bytes::copy_from_slice(&all[..at(head.end)]), Bytes::slice(&all, at(data.start)..))
                }
                _ => try_join(read(head.clone()), read(data.clone())).await?,
            };
            match part.check((offset, Some(self.uuid)), crc32c, &head, &data) {
                Ok(data) => {
                    let mut heads = self.heads.borrow_mut();
                    heads.retain(|(of, _)| *of != offset);
                    // Nobody needs it again if this was all
                    if (data.len() as u64) < length {
                        heads.push_back((offset, head));
                    }
                    if heads.len() > HEADS {
                        heads.pop_front();
                    }
                    return Ok(data);
                }
                // It may have happened on the way
                Err(_) if !is_again => is_again = true,
                Err(error) => return Err(damaged(error.to_string())),
            }
        }
    }
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/archive.rs"]
mod tests;
