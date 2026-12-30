use std::path::PathBuf;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use ouroblob_meta::Meta;
use ouroblob_meta::NodeRecord;
use ouroblob_meta::ShelfState;
use ouroblob_shelf::Shelf;

use crate::Error;
use crate::NodeOptions;
use crate::ShelfOptions;
use crate::probe::probe;

/// Controls the shelves of a node: opens them, and keeps the cluster informed.
///
/// It has one thread to itself, and hands clones of the shelves to those that
/// read and write.
#[derive(Debug)]
pub struct Ctl<M> {
    meta: M,
    options: NodeOptions,
    started_ms: u64,
    /// In the order of the options.
    slots: Vec<Slot>,
}

/// The place of a shelf, whether it could be opened or not.
#[derive(Debug)]
struct Slot {
    options: ShelfOptions,
    /// Open and claimed, or why not.
    shelf: Result<Shelf, Error>,
}

impl<M: Meta> Ctl<M> {
    /// Claims the node, and opens and claims its shelves.
    ///
    /// A shelf that can't be used doesn't stop the others: see
    /// [`problems`](Self::problems).
    ///
    /// # Errors
    ///
    /// When the node can't be claimed. After a crash that is so until the claims
    /// of the last process have ended.
    pub async fn start(meta: M, options: NodeOptions) -> Result<Self, Error> {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        let started_ms = u64::try_from(since.as_millis()).unwrap_or(u64::MAX);
        let mut ctl = Self { meta, options, started_ms, slots: Vec::new() };
        ctl.meta.claim_node(ctl.options.id, ctl.record()).await?;
        for options in ctl.options.shelves.clone() {
            let shelf = ctl.open(&options).await;
            match &shelf {
                Ok(shelf) => {
                    tracing::info!(dir = %options.dir.display(), shelf = %shelf.info().id, "opened")
                }
                Err(error) => tracing::error!(dir = %options.dir.display(), %error, "can't use the shelf"),
            }
            ctl.slots.push(Slot { options, shelf });
        }
        Ok(ctl)
    }

    /// Returns the shelves that can be used.
    pub fn shelves(&self) -> impl Iterator<Item = &Shelf> {
        self.slots.iter().filter_map(|slot| slot.shelf.as_ref().ok())
    }

    /// Returns the directories of the shelves that can't be used, and why.
    pub fn problems(&self) -> impl Iterator<Item = (&PathBuf, &Error)> {
        self.slots.iter().filter_map(|slot| Some((&slot.options.dir, slot.shelf.as_ref().err()?)))
    }

    /// Registers, opens and claims a shelf. A crash at any point is fine: the
    /// next start goes on from there.
    async fn open(&self, options: &ShelfOptions) -> Result<Shelf, Error> {
        let found = probe(&options.dir, options.disk, &self.options.zone).await?;
        let uuid = found.uuid;
        let record = self.meta.register_shelf(found).await?;
        let id = record.id;

        // Later its data must be there: an empty disk would hide that it's lost
        let new = record.state == ShelfState::Registered;
        let opened = ouroblob_shelf::ShelfOptions { id, uuid, disk: options.disk, create: new };
        let shelf = Shelf::open(&options.dir, opened).await?;
        if new {
            self.meta.set_shelf_state(uuid, ShelfState::Active).await?;
        }
        self.meta.claim_shelf(id, self.options.id).await?;
        Ok(shelf)
    }

    /// What the cluster is told about the node.
    fn record(&self) -> NodeRecord {
        NodeRecord {
            zone: self.options.zone.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            started_ms: self.started_ms,
            ..NodeRecord::default()
        }
    }
}
