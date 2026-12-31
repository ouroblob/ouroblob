//! What people do with shelves: take them out of service, and forget about them.

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Write;
use std::path::Path;

use compio::runtime::Runtime;
use ouroblob_catalog::ARCHIVE_FILESYSTEM;
use ouroblob_catalog::Groups;
use ouroblob_catalog::RecordCatalog;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Cluster;
use ouroblob_meta::DRAINED_FORMAT;
use ouroblob_meta::GROUP_DATA;
use ouroblob_meta::GROUP_PARITY;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::RecordVersion;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfRecord;
use ouroblob_meta::ShelfRecords;
use ouroblob_meta::ShelfState;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use serde::Deserialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// What to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Task {
    List,
    /// Let them become empty.
    Drain(Which),
    /// Use them again.
    Undrain(Which),
    /// Give up on a shelf for good, once nothing needs it any more.
    Forget(ShelfId),
}

/// Some shelves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Which {
    Shelf(ShelfId),
    /// All that a node has now.
    Node(NodeId),
}

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// Does it, and returns what to tell about it.
pub(crate) fn run(runtime: &Runtime, config: &Path, task: Task) -> Result<String, Error> {
    let work = async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await?;
        let done = work(&meta, task).await;
        meta.close().await?;
        done
    };
    runtime.block_on(work)
}

async fn work(meta: &(impl Meta + Cluster + Records + Clone), task: Task) -> Result<String, Error> {
    let ShelfRecords { found: mut shelves, damaged } = meta.shelf_records().await?;
    // An archive is no disk
    shelves.retain(|(record, _)| record.shelf.filesystem != ARCHIVE_FILESYSTEM);
    let owners: HashMap<_, _> = meta.shelf_list().await?.into_iter().collect();
    let find = |shelf: ShelfId| {
        let found = shelves.iter().find(|(record, _)| record.id == shelf);
        found.cloned().ok_or_else(|| Error::Shelf(format!("there is no shelf {shelf}")))
    };
    let mut told = String::new();
    let mut tell = |line: String| writeln!(told, "{line}").expect("a text takes all");
    match task {
        Task::List => {
            // The device is that of the day when the disk was new here
            let title = "DISK, WITH ITS FIRST DEVICE NAME";
            tell(format!("{:<8}{:<12}{:<8}{:<10}{title}", "SHELF", "STATE", "NODE", "SIZE"));
            for (ShelfRecord { id, state, shelf, .. }, _) in &shelves {
                let node = owners.get(id).map_or("-".to_owned(), NodeId::to_string);
                let size = format!("{} GiB", shelf.capacity_bytes >> 30);
                let disk = [&shelf.disk.to_string(), &shelf.device, &shelf.serial, &shelf.uuid.to_string()];
                let disk = disk.into_iter().filter(|part| !part.is_empty()).cloned().collect::<Vec<_>>();
                // Each column is padded only as a text
                let state = format!("{state:?}").to_lowercase();
                tell(format!("{:<8}{state:<12}{node:<8}{size:<10}{}", id.to_string(), disk.join(" ")));
            }
        }
        Task::Drain(which) | Task::Undrain(which) => {
            let chosen = match which {
                Which::Shelf(shelf) => vec![find(shelf)?],
                Which::Node(node) => {
                    let of_node =
                        |found: &&(ShelfRecord, RecordVersion)| owners.get(&found.0.id) == Some(&node);
                    shelves.iter().filter(of_node).cloned().collect()
                }
            };
            if chosen.is_empty() {
                let reason = "it has no shelves now. If it is gone, name each of its shelves";
                return Err(Error::Shelf(reason.to_owned()));
            }
            // Older gateways could still write to a shelf that nobody has seen for long, and older
            // nodes don't tell that they write nothing more to it
            if matches!(task, Task::Drain(_)) && meta.config_get(CLUSTER_FORMAT).await? < DRAINED_FORMAT {
                let reason = "all parts of the cluster must have version 0.2.0 or newer for that. Upgrade \
                              them, and then run `ouroblob finish-upgrade <config file>`";
                return Err(Error::Shelf(reason.to_owned()));
            }
            // Groups can't leave a node if there are too few others, and would stay for ever
            let (data, parity) = (meta.config_get(GROUP_DATA).await?, meta.config_get(GROUP_PARITY).await?);
            let needed = (data.get() + parity) as usize;
            let is_chosen = |shelf: ShelfId| chosen.iter().any(|(record, _)| record.id == shelf);
            let nodes = |with_chosen: bool| {
                let active = shelves.iter().filter(|(record, _)| record.state == ShelfState::Active);
                let left = active.filter(|(record, _)| with_chosen || !is_chosen(record.id));
                left.filter_map(|(record, _)| owners.get(&record.id)).collect::<HashSet<_>>().len()
            };
            let (before, after) = (nodes(true), nodes(false));
            if matches!(task, Task::Drain(_)) && parity > 0 && after < before && after < needed {
                let first =
                    RecordCatalog::new(meta.clone()).group_walk(None, 1).await.map_err(Error::Catalog)?;
                if !first.found.is_empty() || !first.damaged.is_empty() {
                    return Err(Error::Shelf(format!(
                        "old data is in groups of {needed} volumes, each on another node, and only {after} nodes \
                         would be left. Add a node first"
                    )));
                }
            }
            for (ShelfRecord { id, state, shelf, .. }, _) in chosen {
                match (task, state) {
                    (Task::Drain(_), ShelfState::Active) => {
                        meta.shelf_set_state(shelf.uuid, state, ShelfState::Draining).await?;
                        tell(format!("shelf {id} gets no new data, and the compactor empties it"));
                    }
                    (Task::Drain(_), ShelfState::Draining) => {
                        tell(format!("shelf {id} is being emptied already"));
                    }
                    (Task::Drain(_), ShelfState::Drained) => tell(format!("shelf {id} is empty already")),
                    (Task::Undrain(_), ShelfState::Draining | ShelfState::Drained) => {
                        meta.shelf_set_state(shelf.uuid, state, ShelfState::Active).await?;
                        tell(format!("shelf {id} is used again"));
                    }
                    (Task::Undrain(_), ShelfState::Active) => tell(format!("shelf {id} is in use")),
                    (_, ShelfState::Registered) => {
                        return Err(Error::Shelf(format!("shelf {id} was never used")));
                    }
                    _ => return Err(Error::Shelf(format!("shelf {id} was forgotten"))),
                }
            }
        }
        Task::Forget(id) => {
            let (ShelfRecord { state, shelf, .. }, version) = find(id)?;
            // The record stays, so that no node ever uses the disk or its number again
            let is_forgotten = match state {
                ShelfState::Removed => true,
                ShelfState::Drained => {
                    meta.shelf_replace_state(shelf.uuid, version, ShelfState::Removed).await?
                }
                _ => false,
            };
            if !is_forgotten {
                return Err(Error::Shelf(format!(
                    "objects may still need shelf {id}: drain it first, and wait until it is drained"
                )));
            }
            tell(match owners.get(&id) {
                Some(node) => format!(
                    "shelf {id} is forgotten. Node {node} lets go of its disk after some seconds: it has the UUID \
                     {}, unmount it and take it out",
                    shelf.uuid
                ),
                None => format!("shelf {id} is forgotten, and no node uses its disk any more"),
            });
            let is_away = |(record, _): &&(ShelfRecord, RecordVersion)| {
                let has_data = matches!(record.state, ShelfState::Active | ShelfState::Draining);
                has_data && !owners.contains_key(&record.id)
            };
            let away: Vec<_> =
                shelves.iter().filter(is_away).map(|(record, _)| record.id.to_string()).collect();
            if !away.is_empty() {
                let away = away.join(", ");
                tell(format!("no node has these, which may have data: {away}. Was a wrong disk taken out?"));
            }
        }
    }
    for error in damaged {
        tell(format!("the record of one more shelf can't be read, so nothing was done with it: {error}"));
    }
    Ok(told)
}

#[cfg(test)]
#[path = "tests/shelves.rs"]
mod tests;
