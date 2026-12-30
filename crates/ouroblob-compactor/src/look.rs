//! How it is found out what is used in a volume.

use std::pin::pin;
use std::time::Instant;

use futures_util::StreamExt;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::now_ms;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKey;
use crate::known::Known;
use crate::known::Usage;
use crate::volume_chunks::all_chunks;

impl<C: Catalog, M: Cluster, N: Nodes> Compactor<C, M, N> {
    /// Whether something is so old that everybody who wrote to it has told the catalog, or
    /// never will. What nothing uses then stays so.
    pub(crate) fn is_old(&self, since_ms: u64) -> bool {
        let min_age = u64::try_from(self.options.min_age.as_millis()).unwrap_or(u64::MAX);
        now_ms().saturating_sub(since_ms) >= min_age
    }

    /// Looks what is used in an old volume, unless that is known. Returns whether nothing
    /// is, and wasn't either when it was looked at the last time, for those who may still
    /// read something.
    pub(crate) async fn volume_is_over(&self, volume: &VolumeInfo) -> bool {
        let known = self.known.get(volume.key);
        match known {
            Some(Known::Unused { since }) if since.elapsed() < self.options.delete_delay => return false,
            Some(Known::Used { at, .. }) if at.elapsed() < self.options.look_again => return false,
            Some(Known::Damaged { is_unused, .. }) => return is_unused,
            _ => {}
        }
        // It would only take time
        if !self.nodes.can_read(volume.key.shelf) {
            return false;
        }
        let usage = match self.volume_look(volume.key).await {
            Ok(usage) => usage,
            Err(error) => {
                self.note_unknown(volume, &error);
                return false;
            }
        };
        let now = Instant::now();
        if usage.chunks > 0 {
            self.known.set(volume.key, Known::Used { at: now, usage });
            return false;
        }
        if matches!(known, Some(Known::Unused { .. })) {
            return true;
        }
        self.known.set(volume.key, Known::Unused { since: now });
        false
    }

    /// Notes that a volume must stay, since nobody can tell what is used in it.
    pub(crate) fn note_unknown(&self, volume: &VolumeInfo, error: &Error) {
        match error {
            Error::Damaged { .. } => self.known.set(volume.key, Known::damaged()),
            _ if error.may_pass() => {}
            _ => {
                let usage = Usage::unknown(volume.length);
                self.known.set(volume.key, Known::Used { at: Instant::now(), usage });
            }
        }
        self.note_problem();
        tracing::warn!(volume = %volume.key, %error, "a volume stays, as nobody can tell what is used");
    }

    /// Finds out how much of a volume is used.
    async fn volume_look(&self, volume: VolumeKey) -> Result<Usage, Error> {
        self.count(|numbers| numbers.volumes_read += 1);
        let mut chunks = pin!(all_chunks(&self.catalog, &self.nodes, &self.rate, volume));
        let mut usage = Usage::default();
        while let Some(chunk) = chunks.next().await {
            let (size, used) = chunk?;
            usage.all += size;
            if let Some(used) = used {
                usage.chunks += 1;
                usage.bytes += size;
                usage.unique += used.listed.length / used.chunk.offsets.len().max(1) as u64;
            }
        }
        Ok(usage)
    }
}
