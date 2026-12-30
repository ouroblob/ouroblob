//! How the space of volumes is freed that hold little or nothing that is used.

use std::time::Instant;

use ouroblob_catalog::Catalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::VolumeKind;
use crate::again::again;
use crate::known::Known;

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Frees what it can of the volumes that are in no group. One that fails doesn't stop
    /// the others.
    pub(crate) async fn free_all(&self) {
        for volume in &self.old_volumes() {
            self.step().await;
            if self.survey.borrow().is_free(volume.key) {
                self.volume_tend(volume).await;
            }
        }
    }

    /// Does the next step to free an old volume in no group, if there is one to do now.
    pub(crate) async fn volume_tend(&self, volume: &VolumeInfo) {
        let freed = match volume.kind {
            VolumeKind::Data => self.volume_free(volume).await,
            VolumeKind::Parity => self.parity_free(volume).await,
        };
        if let Err(error) = freed {
            self.note_unknown(volume, &error);
            self.known.put_off(volume.key);
        }
    }

    /// Moves what is used out of the volumes that hold little of it, and are in no group.
    pub(crate) async fn empty_all(&self) {
        for volume in &self.old_volumes() {
            self.step().await;
            if !self.survey.borrow().is_free(volume.key) || !self.can_ask(volume.key.shelf) {
                continue;
            }
            let Some(Known::Used { usage, .. }) = self.known.get(volume.key) else { continue };
            if !usage.is_little(self.options.max_used) {
                continue;
            }
            // Its chunks would be safe, but not those of the others
            match self.volume_is_grouped(volume.key).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(error) => {
                    self.note_unknown(volume, &error);
                    continue;
                }
            }
            match self.volume_empty(volume).await {
                Ok(()) => {
                    self.known.forget(volume.key);
                    self.volume_is_over(volume).await;
                }
                Err(error) => self.note_unknown(volume, &error),
            }
        }
    }

    /// Returns the old volumes that are in no group.
    pub(crate) fn old_volumes(&self) -> Vec<VolumeInfo> {
        let survey = self.survey.borrow();
        let volumes = survey.volumes.values().flat_map(|volumes| volumes.values());
        let old = volumes.filter(|volume| {
            let is_old = volume.closed_ms.is_some_and(|closed_ms| self.is_old(closed_ms));
            is_old && !survey.is_grouped(volume.key)
        });
        old.copied().collect()
    }

    /// Does the next step to free an old volume. An error leaves it as it is.
    async fn volume_free(&self, volume: &VolumeInfo) -> Result<(), Error> {
        if self.volume_is_over(volume).await {
            // The others of a group may need it, whatever is in it
            if self.volume_is_grouped(volume.key).await? {
                return Ok(());
            }
            return self.volume_delete(volume).await;
        }
        Ok(())
    }

    /// Asks again whether a volume is in a group, as whoever has listed the groups may have
    /// missed one.
    async fn volume_is_grouped(&self, volume: VolumeKey) -> Result<bool, Error> {
        let find = async || self.catalog.group_find(volume.shelf, volume.volume, Read::Fresh).await;
        Ok(again(find).await?.is_some())
    }

    /// Frees parity whose group was never written, or is gone. Nobody reads it.
    async fn parity_free(&self, volume: &VolumeInfo) -> Result<(), Error> {
        match self.known.get(volume.key) {
            Some(Known::Unused { since }) if since.elapsed() >= self.options.delete_delay => {
                // Whoever has listed the groups may have missed one
                if self.volume_is_grouped(volume.key).await? {
                    return Ok(());
                }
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
        self.survey.borrow_mut().volume_forget(volume.key);
        self.count(|numbers| {
            numbers.volumes_freed += 1;
            numbers.bytes_freed += volume.length;
        });
        tracing::debug!(volume = %volume.key, "deleted a volume");
        Ok(())
    }
}
