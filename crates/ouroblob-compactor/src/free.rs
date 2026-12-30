//! How the space of volumes is freed that hold little or nothing that is used.

use std::pin::pin;
use std::time::Instant;

use futures_util::StreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;
use ouroblob_types::ShelfId;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKind;
use crate::cluster_view::ClusterView;
use crate::known::Known;
use crate::volume_chunks::used_chunks;

/// How much of a volume is used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Usage {
    chunks: u64,
    bytes: u64,
}

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Frees what it can on all shelves. One that fails doesn't stop the others.
    pub(crate) async fn free_all(&self, view: &ClusterView) {
        let mut shelves: Vec<_> = view.shelves.keys().copied().collect();
        shelves.sort_unstable();
        for shelf in shelves {
            if let Err(error) = self.shelf_free(view, shelf).await {
                self.note_problem();
                tracing::warn!(%shelf, %error, "can't look for unused volumes");
            }
        }
    }

    async fn shelf_free(&self, view: &ClusterView, shelf: ShelfId) -> Result<(), Error> {
        let volumes = self.nodes.volume_list(shelf).await?;
        let keys: Vec<_> = volumes.iter().map(|volume| volume.key).collect();
        self.known.retain(shelf, |key| keys.contains(key));
        for volume in volumes {
            if !self.is_old(&volume) || volume.kind != VolumeKind::Data {
                continue;
            }
            if let Err(error) = self.volume_free(view, &volume).await {
                match error {
                    Error::Damaged { .. } => {
                        self.known.set(volume.key, Known::Damaged { unlisted_since: None, is_unused: false });
                    }
                    _ if error.may_pass() => {}
                    _ => self.known.set(volume.key, Known::Used { at: Instant::now() }),
                }
                self.note_problem();
                tracing::warn!(volume = %volume.key, %error, "a volume stays, as nobody can tell what is used");
            }
        }
        Ok(())
    }

    /// Whether a volume was closed so long ago that everybody who wrote to it has told
    /// the catalog, or never will. What nothing uses then stays so.
    fn is_old(&self, volume: &VolumeInfo) -> bool {
        let min_age = u64::try_from(self.options.min_age.as_millis()).unwrap_or(u64::MAX);
        volume.closed_ms.is_some_and(|closed_ms| now_ms().saturating_sub(closed_ms) >= min_age)
    }

    /// Does the next step to free an old volume. An error leaves it as it is.
    async fn volume_free(&self, view: &ClusterView, volume: &VolumeInfo) -> Result<(), Error> {
        let known = self.known.get(volume.key);
        match known {
            Some(Known::Unused { since }) if since.elapsed() < self.options.delete_delay => return Ok(()),
            Some(Known::Used { at }) if at.elapsed() < self.options.look_again => return Ok(()),
            Some(Known::Damaged { is_unused: true, .. }) => return self.volume_delete(volume).await,
            Some(Known::Damaged { .. }) => return Ok(()),
            _ => {}
        }
        let mut usage = self.volume_look(volume).await?;
        if usage.chunks == 0 && matches!(known, Some(Known::Unused { .. })) {
            return self.volume_delete(volume).await;
        }
        if usage.chunks > 0 && (usage.bytes as f64) < self.options.max_used * volume.length as f64 {
            self.volume_empty(view, volume).await?;
            usage = self.volume_look(volume).await?;
        }
        let now = Instant::now();
        let known = if usage.chunks == 0 { Known::Unused { since: now } } else { Known::Used { at: now } };
        self.known.set(volume.key, known);
        Ok(())
    }

    /// Finds out how much of a volume is used.
    async fn volume_look(&self, volume: &VolumeInfo) -> Result<Usage, Error> {
        self.count(|numbers| numbers.volumes_read += 1);
        let mut chunks = pin!(used_chunks(&self.catalog, &self.nodes, &self.rate, volume.key));
        let mut usage = Usage::default();
        while let Some(used) = chunks.next().await {
            usage.chunks += 1;
            usage.bytes += used?.listed.length;
        }
        Ok(usage)
    }

    /// Deletes a volume. Nothing in it was used when it was looked at twice.
    async fn volume_delete(&self, volume: &VolumeInfo) -> Result<(), Error> {
        self.nodes.volume_delete(volume.key).await?;
        self.count(|numbers| {
            numbers.volumes_freed += 1;
            numbers.bytes_freed += volume.length;
        });
        tracing::debug!(volume = %volume.key, "deleted a volume");
        Ok(())
    }
}
