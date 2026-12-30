//! How the space of volumes is freed that hold little or nothing that is used.

use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Groups;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::cluster_view::ClusterView;
use crate::known::Known;
use crate::survey::Survey;

impl<C: Catalog + Groups, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Frees what it can of the volumes that are in no group. One that fails doesn't stop
    /// the others.
    pub(crate) async fn free_all(&self, view: &ClusterView, survey: &Survey) {
        for volume in survey.volumes.values().flat_map(|volumes| volumes.values()) {
            if survey.grouped.contains_key(&volume.key)
                || !volume.closed_ms.is_some_and(|closed_ms| self.is_old(closed_ms))
            {
                continue;
            }
            let freed = match volume.kind {
                VolumeKind::Data => self.volume_free(view, volume).await,
                VolumeKind::Parity => self.parity_free(volume).await,
            };
            if let Err(error) = freed {
                self.note_unknown(volume, &error);
            }
        }
    }

    /// Does the next step to free an old volume. An error leaves it as it is.
    async fn volume_free(&self, view: &ClusterView, volume: &VolumeInfo) -> Result<(), Error> {
        if self.volume_is_over(volume).await {
            // The others of a group may need it, whatever is in it
            let VolumeKey { shelf, volume: id } = volume.key;
            if self.catalog.group_find(shelf, id, Read::Fresh).await?.is_some() {
                return Ok(());
            }
            return self.volume_delete(volume).await;
        }
        let is_little = |bytes: u64| (bytes as f64) < self.options.max_used * volume.length as f64;
        if let Some(Known::Used { usage, .. }) = self.known.get(volume.key)
            && is_little(usage.bytes)
        {
            self.volume_empty(view, volume).await?;
            self.known.forget(volume.key);
            self.volume_is_over(volume).await;
        }
        Ok(())
    }

    /// Frees parity whose group was never written, or is gone. Nobody reads it.
    async fn parity_free(&self, volume: &VolumeInfo) -> Result<(), Error> {
        match self.known.get(volume.key) {
            Some(Known::Unused { since }) if since.elapsed() >= self.options.delete_delay => {
                self.volume_delete(volume).await
            }
            Some(Known::Unused { .. }) => Ok(()),
            _ => {
                self.known.set(volume.key, Known::Unused { since: Instant::now() });
                Ok(())
            }
        }
    }

    /// Deletes a volume. Nothing in it was used when it was looked at twice.
    pub(crate) async fn volume_delete(&self, volume: &VolumeInfo) -> Result<(), Error> {
        self.nodes.volume_delete(volume.key).await?;
        self.count(|numbers| {
            numbers.volumes_freed += 1;
            numbers.bytes_freed += volume.length;
        });
        tracing::debug!(volume = %volume.key, "deleted a volume");
        Ok(())
    }
}
