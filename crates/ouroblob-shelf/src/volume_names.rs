use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use compio::fs::OpenOptions;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream;
use ouroblob_types::VolumeId;

use crate::directory::Directory;
use crate::error::Error;
use crate::format::check;
use crate::format::seal;
use crate::format::u64_at;
use crate::lock::Lock;
use crate::shelf::NEW;
use crate::shelf::volume_name;

const LIST: &str = "volumes.list";
const NEW_LIST: &str = "volumes.list.new";
/// How many numbers can be given out until the list is written again. After a crash, all of
/// them are looked at.
#[cfg(not(compio_sim))]
const BLOCK: u64 = 16;
/// Few, so that simulations write the list more often.
#[cfg(compio_sim)]
const BLOCK: u64 = 3;
/// More than any list allows. Each number is looked for when the shelf is opened.
const MAX_BLOCK: u64 = 1 << 16;
/// How many files are looked at in parallel.
const LOOKS: usize = 64;

/// Knows which volumes a shelf has. Nobody else changes its directories while it is open.
///
/// Linux can't list a directory without making a thread wait for the disk. So a file says
/// which numbers there can be, and the rest is remembered.
#[derive(Debug, Default)]
pub(crate) struct VolumeNames {
    names: Mutex<Names>,
    /// Held while the list is written.
    saving: futures_util::lock::Mutex<()>,
}

#[derive(Debug, Default)]
struct Names {
    volumes: BTreeSet<u64>,
    trash: BTreeSet<u64>,
    /// Those that may have the name for their creation, or may not be on disk.
    unfinished: BTreeSet<u64>,
    /// The next number that is given out.
    next: u64,
    /// The first one that the list doesn't allow.
    limit: u64,
}

impl VolumeNames {
    /// Writes the list of a shelf without volumes. The caller syncs the directory.
    pub(crate) async fn create(index: &Directory) -> Result<(), Error> {
        VolumeList { next: 1, limit: 1, ..VolumeList::default() }.save(index).await
    }

    /// Looks for the volumes that the list allows, and removes what is left of those whose
    /// creation didn't finish.
    ///
    /// A process that has crashed may have confirmed what only the system has, so that is put
    /// on disk. Returns also whether this has worked.
    pub(crate) async fn open(
        index: &Directory,
        volumes: &Directory,
        trash: &Directory,
    ) -> Result<(Self, bool), Error> {
        let invalid = |reason| Error::Invalid { path: index.path_of(LIST), reason };
        let list = match index.read(LIST).await {
            Err(error) if error.is_not_found() => return Err(invalid("it is missing")),
            content => VolumeList::decode(&content?).map_err(invalid)?,
        };
        let whole = list.whole.iter().map(|number| (*number, false));
        let open = list.open.iter().copied().chain(list.next..list.limit).map(|number| (number, true));
        let mut looks = stream::iter(whole.chain(open))
            .map(async |(number, is_open)| {
                let name = volume_name(VolumeId::new(number));
                if is_open {
                    volumes.remove_file(&(name.clone() + NEW)).await?;
                }
                let in_volumes = volumes.has(&name).await?;
                let in_trash = !in_volumes && trash.has(&name).await?;
                let sync = async {
                    let file = volumes.open_file(&name, OpenOptions::new().read(true)).await?;
                    file.sync_data().await.map_err(Error::io(volumes.path_of(&name)))
                };
                let is_synced = !in_volumes || !is_open || sync.await.is_ok();
                Ok::<_, Error>((number, in_volumes, in_trash, is_synced))
            })
            .buffer_unordered(LOOKS);
        let mut names = Names { next: list.next, limit: list.limit, ..Names::default() };
        while let Some((number, in_volumes, in_trash, is_synced)) = looks.try_next().await? {
            if in_volumes {
                names.volumes.insert(number);
            }
            if in_trash {
                names.trash.insert(number);
            }
            if in_volumes || in_trash {
                names.next = names.next.max(number + 1);
            }
            if !is_synced {
                names.unfinished.insert(number);
            }
        }
        let all_synced = names.unfinished.is_empty();
        Ok((Self { names: Mutex::new(names), ..Self::default() }, all_synced))
    }

    fn lock(&self) -> MutexGuard<'_, Names> {
        // Whoever panics with it has changed nothing, or all it wanted
        self.names.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the id of a new volume. Once the name for its creation is gone, it is
    /// [`finished`](Self::finished).
    pub(crate) async fn next_id(&self, index: &Directory, lock: &Lock) -> Result<VolumeId, Error> {
        let take = || {
            let mut names = self.lock();
            (names.next < names.limit).then(|| {
                let number = names.next;
                names.next += 1;
                names.unfinished.insert(number);
                VolumeId::new(number)
            })
        };
        loop {
            if let Some(id) = take() {
                return Ok(id);
            }
            let _saving = self.saving.lock().await;
            // Somebody else may have written the list in the meantime
            if let Some(id) = take() {
                return Ok(id);
            }
            let list = {
                let names = self.lock();
                let unclosed = lock.unclosed();
                let is_open = |number: &u64| {
                    names.unfinished.contains(number) || unclosed.contains(&VolumeId::new(*number))
                };
                let (mut open, whole): (Vec<_>, Vec<_>) =
                    names.volumes.union(&names.trash).copied().partition(is_open);
                // Those that aren't created yet
                let is_new = |number: &&u64| !names.volumes.contains(number) && !names.trash.contains(number);
                open.extend(names.unfinished.iter().filter(is_new));
                VolumeList { next: names.next, limit: names.next + BLOCK, whole, open }
            };
            list.save(index).await?;
            index.sync().await?;
            self.lock().limit = list.limit;
        }
    }

    /// Notes that a volume has its name.
    pub(crate) fn created(&self, id: VolumeId) {
        self.lock().volumes.insert(id.get());
    }

    /// Notes that the name for the creation of a volume is gone, whether that has worked or
    /// not.
    pub(crate) fn finished(&self, id: VolumeId) {
        self.lock().unfinished.remove(&id.get());
    }

    /// Notes that a volume was moved to the trash.
    pub(crate) fn trashed(&self, id: VolumeId) {
        let mut names = self.lock();
        names.volumes.remove(&id.get());
        names.trash.insert(id.get());
    }

    /// Notes that a volume is no longer in the trash either.
    pub(crate) fn removed(&self, id: VolumeId) {
        self.lock().trash.remove(&id.get());
    }

    /// Returns the volumes, sorted by their id.
    pub(crate) fn volumes(&self) -> Vec<VolumeId> {
        self.lock().volumes.iter().copied().map(VolumeId::new).collect()
    }

    /// Returns those in the trash that may be removed: the one with the highest number of all
    /// stays, as it keeps the number from being used again.
    pub(crate) fn trash(&self) -> Vec<VolumeId> {
        let names = self.lock();
        let highest = names.volumes.last().max(names.trash.last());
        let others = names.trash.iter().filter(|number| Some(*number) != highest);
        others.copied().map(VolumeId::new).collect()
    }
}

/// The bytes of a list before its numbers.
const HEAD: usize = 64;
const MAGIC: &[u8; 8] = b"OUROLIST";
const VERSION: u16 = 1;

/// The content of `volumes.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct VolumeList {
    /// The numbers from here on, up to the limit, were not given out when this was written,
    /// but can be since.
    next: u64,
    /// No volume has this number or a higher one.
    limit: u64,
    /// The volumes that are on disk, also those in the trash.
    whole: Vec<u64>,
    /// Those that were being created or written.
    open: Vec<u64>,
}

impl VolumeList {
    /// Replaces the list on disk. The caller syncs the directory.
    async fn save(&self, index: &Directory) -> Result<(), Error> {
        index.remove_file(NEW_LIST).await?;
        index.create_file(NEW_LIST, self.encode()).await?;
        index.rename(NEW_LIST, index, LIST).await
    }

    fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0; HEAD];
        buf[0..8].copy_from_slice(MAGIC);
        buf[8..10].copy_from_slice(&VERSION.to_le_bytes());
        buf[16..24].copy_from_slice(&self.next.to_le_bytes());
        buf[24..32].copy_from_slice(&self.limit.to_le_bytes());
        buf[32..40].copy_from_slice(&(self.whole.len() as u64).to_le_bytes());
        for number in self.whole.iter().chain(&self.open) {
            buf.extend_from_slice(&number.to_le_bytes());
        }
        buf.extend_from_slice(&[0; 4]);
        seal(&mut buf);
        buf
    }

    fn decode(buf: &[u8]) -> Result<Self, &'static str> {
        if buf.len() < HEAD + 4 || !(buf.len() - HEAD - 4).is_multiple_of(8) {
            return Err("wrong length");
        }
        check(buf, MAGIC, VERSION)?;
        let mut whole: Vec<_> = (HEAD..buf.len() - 4).step_by(8).map(|at| u64_at(buf, at)).collect();
        let count = usize::try_from(u64_at(buf, 32)).ok().filter(|count| *count <= whole.len());
        let open = whole.split_off(count.ok_or("wrong number of volumes")?);
        let (next, limit) = (u64_at(buf, 16), u64_at(buf, 24));
        if next > limit || limit - next > MAX_BLOCK || whole.iter().chain(&open).any(|number| *number >= next)
        {
            return Err("impossible numbers of volumes");
        }
        Ok(Self { next, limit, whole, open })
    }
}

#[cfg(test)]
#[path = "tests/volume_names.rs"]
mod tests;
