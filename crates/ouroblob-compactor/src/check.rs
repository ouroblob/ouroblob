//! How damage is found in data that nobody reads.

use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use ouroblob_catalog::Catalog;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::now_ms;
use ouroblob_shelf::VolumeParser;

use crate::Compactor;
use crate::Error;
use crate::Nodes;
use crate::VolumeInfo;
use crate::VolumeKind;
use crate::restore::PIECE;
use crate::survey::Known;

/// How often a node may fail to read the same bytes.
const ATTEMPTS: u32 = 3;
/// How long to wait before it is asked again.
const PAUSE: Duration = Duration::from_secs(1);

impl<C: Catalog, M: Cluster + Meta, N: Nodes> Compactor<C, M, N> {
    /// Reads the volumes whose turn it is, and notes which are damaged. Stops after a while,
    /// for the other work, and goes on in the next round.
    pub(crate) async fn check_all(&self) {
        let start = Instant::now();

        // The volumes whose last turn was not the present one, with both. The turn changes once
        // in each interval, for each volume at another time, and doesn't depend on when a
        // compactor was started
        let interval = u64::try_from(self.options.check_interval.as_millis()).unwrap_or(u64::MAX).max(1);
        let mut due = Vec::new();
        {
            let survey = self.survey.borrow();
            let mut checked = self.checked.borrow_mut();
            checked
                .retain(|key, _| survey.volume(*key).is_some() || !survey.volumes.contains_key(&key.shelf));
            for volume in survey.volumes.values().flat_map(|volumes| volumes.values()) {
                let is_over = match self.known.get(volume.key) {
                    Some(Known::Damaged { .. }) => true,
                    // The others of a group may need it, whatever is in it
                    Some(Known::Unused { .. }) => !survey.is_grouped(volume.key),
                    _ => false,
                };
                if is_over || !volume.closed_ms.is_some_and(|closed_ms| self.is_old(closed_ms)) {
                    continue;
                }
                let mut hasher = DefaultHasher::new();
                volume.key.hash(&mut hasher);
                let turn = now_ms().saturating_add(hasher.finish() % interval) / interval;
                // Nobody knows about the first one, but the next one comes
                let last = *checked.entry(volume.key).or_insert(turn);
                if last != turn {
                    due.push((last, turn, *volume));
                }
            }
        }

        // Those first that have waited for the longest time
        due.sort_by_key(|(last, ..)| *last);
        let turns: HashMap<_, _> = due.iter().map(|(_, turn, volume)| (volume.key, *turn)).collect();
        let check = async |volume: VolumeInfo| {
            if start.elapsed() >= self.options.repair_interval {
                return;
            }
            // It may be deleted by now
            if self.survey.borrow().volume(volume.key).is_none() || !self.can_ask(volume.key.shelf) {
                return;
            }
            let VolumeInfo { key, length, kind, .. } = volume;
            // The parser may keep a whole chunk
            let _slot = self.chunk_slots.take().await;
            let read_all = async {
                let damaged = |reason: String| Error::Damaged { volume: key, reason };
                // That something can't be read doesn't mean that the node can't do anything
                let nodes = self.nodes.patient();
                let mut parser = VolumeParser::new(key.shelf, key.volume, length);
                let mut start = 0;
                while start < length {
                    let end = length.min(start + PIECE);
                    self.nodes.take(key.shelf, end - start).await;
                    let mut attempt = 1;
                    let bytes = loop {
                        match nodes.volume_read(key, start..end).await {
                            Err(Error::Node(reason)) if attempt == ATTEMPTS => {
                                // If it does other things, the disk is to blame
                                nodes.volume_list(key.shelf).await?;
                                return Err(damaged(reason));
                            }
                            Err(Error::Node(_)) => attempt += 1,
                            result => break result?,
                        }
                        sleep(PAUSE).await;
                    };
                    start = end;
                    // The node checks parity itself
                    if kind == VolumeKind::Data {
                        parser.push(&bytes);
                        while parser.next_chunk().map_err(|error| Error::of_bytes(key, &error))?.is_some() {}
                    }
                }
                if kind == VolumeKind::Data && !parser.is_done() {
                    return Err(damaged("something is missing at the end".to_owned()));
                }
                Ok(())
            };
            match read_all.await {
                Ok(()) => {}
                Err(error @ Error::Damaged { .. }) => self.note_unknown(&volume, &error),
                // Not before its next turn, as it would be the same
                Err(error @ Error::Unknown { .. }) => {
                    self.note_problem();
                    tracing::warn!(volume = %key, %error, "a volume can't be checked, and is left alone");
                }
                Err(error) => {
                    self.note_problem();
                    tracing::warn!(volume = %key, %error, "can't check a volume");
                    return;
                }
            }
            self.checked.borrow_mut().insert(key, turns[&key]);
        };
        self.each_volume(due.into_iter().map(|(.., volume)| volume).collect(), check).await;
    }
}
