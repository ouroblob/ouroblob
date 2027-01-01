//! What people want to know about a cluster at a glance.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::Path;
use std::time::Duration;

use compio::net::TcpStream;
use compio::runtime::Runtime;
use compio::time::timeout;
use futures_util::future::join_all;
use ouroblob_catalog::ARCHIVE_FILESYSTEM;
use ouroblob_catalog::ArchiveRecord;
use ouroblob_catalog::Archives;
use ouroblob_catalog::Checks;
use ouroblob_catalog::Groups;
use ouroblob_catalog::Guards;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_catalog::ShelfCheck;
use ouroblob_catalog::Values;
use ouroblob_meta::Cluster;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::Records;
use ouroblob_meta::ShelfState;
use ouroblob_meta::ShelfStatus;
use ouroblob_meta::Zones;
use ouroblob_meta::namespaces_closed;
use ouroblob_meta::now_ms;
use ouroblob_types::NodeId;
use ouroblob_types::ShelfId;
use serde::Deserialize;
use serde::Serialize;

use crate::config_file;
use crate::config_file::Oxia;
use crate::error::Error;

/// How long a node may take to accept a connection.
const PATIENCE: Duration = Duration::from_secs(3);
/// The compactor looks at all copies every hour. After this, something is wrong with it.
const TOO_OLD: Duration = Duration::from_secs(6 * 60 * 60);

/// The daily check takes some days for hard disks with many small objects, but not this long.
const CHECK_TOO_OLD: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The part that the config files of all programs have.
#[derive(Debug, Deserialize)]
struct Config {
    oxia: Oxia,
}

/// How a cluster is. Its form in JSON is for programs, so it only grows.
#[derive(Debug, PartialEq, Serialize)]
struct Status {
    nodes: Vec<NodeStatus>,
    shelves: Vec<ShelfOfNode>,
    /// The disks that nodes have now.
    total_bytes: u64,
    free_bytes: u64,
    /// What the compactor has found out about the copies of all chunks. Nothing if it has never
    /// looked at all of them.
    copies: Option<Copies>,
    /// What the daily check has found, once there was one.
    check: Option<CheckStatus>,
    groups: GroupsStatus,
    /// From when on the compactor deletes something in the archive, which it doesn't for a while
    /// after each start. Nothing if there is no archive.
    archive_frees_from_ms: Option<u64>,
    /// Where the shelves are.
    zones: BTreeSet<String>,
    /// What somebody should look at, for people.
    problems: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize)]
struct NodeStatus {
    id: u64,
    zone: String,
    address: String,
    version: String,
    started_ms: u64,
    /// Whether it accepts connections from here. Nothing if it serves nobody.
    answers: Option<bool>,
}

#[derive(Debug, PartialEq, Serialize)]
struct ShelfOfNode {
    id: u64,
    uuid: String,
    /// The node that has it now.
    node: Option<u64>,
    zone: String,
    disk: &'static str,
    device: String,
    serial: String,
    /// `online`, `full`, `failing`, `draining`, `drained`, `new` or `away`.
    state: &'static str,
    total_bytes: u64,
    /// Nothing if no node has it.
    free_bytes: Option<u64>,
    volumes: Option<u64>,
}

#[derive(Debug, PartialEq, Serialize)]
struct Copies {
    checked_ms: u64,
    chunks_short: u64,
    chunks_not_repaired: u64,
    records_unread: u64,
    /// Those with several copies on one node.
    chunks_sharing: u64,
    /// Those with several volumes on one node.
    groups_sharing: u64,
    /// Those that need one more node to be whole again.
    groups_waiting: u64,
}

/// The last daily check of all shelves together. `ouroblob check` tells it for each.
#[derive(Debug, PartialEq, Serialize)]
struct CheckStatus {
    /// When it began, for the shelf where that is longest ago.
    began_ms: u64,
    compared: u64,
    bad: u64,
    /// Those of them that were replaced.
    replaced: u64,
}

/// The groups that old data is in, where lost volumes are restored from others.
#[derive(Debug, Default, PartialEq, Serialize)]
struct GroupsStatus {
    total: usize,
    /// Those that have volumes on shelves that are away.
    degraded: usize,
    /// Those that have too many there to restore them.
    unreadable: usize,
    /// Those that would be unreadable without one of the zones.
    unsafe_without_a_zone: usize,
    /// Whether old data goes into no more groups, since a lost zone would destroy them.
    held_back: bool,
}

/// Finds out how a cluster is, and returns it as a text, or as JSON.
pub(crate) fn run(runtime: &Runtime, config: &Path, is_json: bool) -> Result<String, Error> {
    let work = async {
        let config: Config = config_file::read(config, |config: &Config| config.oxia.check()).await?;
        let meta = OxiaMeta::connect(config.oxia.options()).await.map_err(ouroblob_node::Error::from)?;
        look(&meta, &OxiaCatalog::new(meta.clone()), now_ms()).await
    };
    let status = runtime.block_on(work)?;
    if is_json {
        return Ok(serde_json::to_string_pretty(&status).expect("it has only texts and numbers") + "\n");
    }
    Ok(status.text(now_ms()))
}

async fn look(
    meta: &(impl Meta + Cluster + Records),
    catalog: &(impl Groups + Checks + Archives + Guards + Values),
    now_ms: u64,
) -> Result<Status, Error> {
    let failed = |error| Error::from(ouroblob_node::Error::from(error));
    let records = meta.shelf_records().await.map_err(failed)?;
    let damaged = records.damaged;
    // An archive is no disk
    let records = records.found.into_iter().map(|(record, _)| record);
    let records: Vec<_> = records.filter(|record| record.shelf.filesystem != ARCHIVE_FILESYSTEM).collect();
    let nodes = meta.node_list().await.map_err(failed)?;
    let owners = meta.shelf_list().await.map_err(failed)?;
    let stats: BTreeMap<_, _> = meta.shelf_stats_list().await.map_err(failed)?.into_iter().collect();
    let found = meta.compactor_stats().await.map_err(failed)?;
    let (mut groups, mut unread_groups, mut next) = (Vec::new(), 0, None);
    loop {
        let page = catalog.group_walk(next.as_deref(), 1000).await.map_err(Error::Catalog)?;
        groups.extend(page.found);
        unread_groups += page.damaged.len();
        next = page.next;
        if next.is_none() {
            break;
        }
    }
    let checks = catalog.check_list().await.map_err(Error::Catalog)?;
    let archives = catalog.archive_list().await.map_err(Error::Catalog)?;
    let zones = Zones::new(&records, &nodes, &owners, &Zones::default());
    let owners: BTreeMap<_, _> = owners.into_iter().collect();
    let unread = |error| format!("the record of a shelf can't be read, so it isn't shown here: {error}");
    let mut problems: Vec<_> = damaged.iter().map(unread).collect();
    if catalog.guards_lost().await.map_err(Error::Catalog)? > 0 {
        problems.push(
            "Oxia has lost records, so nothing is deleted: put back a backup of it. See skills/backup"
                .to_owned(),
        );
    }
    let (mut lost, mut unread) = (Vec::new(), Vec::new());
    for namespace in catalog.value_namespaces().await.map_err(Error::Catalog)? {
        match catalog.values_are_whole(&[namespace].into()).await {
            Ok(true) => {}
            Ok(false) => lost.push(namespace.to_string()),
            Err(error) => unread.push(format!("{namespace}: {error}")),
        }
    }
    if !lost.is_empty() {
        problems.push(format!(
            "Oxia may have lost keys of users in the namespaces with these ids: {}. So no data of values is \
             deleted, and its space doesn't come back. Find out why, and bring back the shard or a backup of \
             all namespaces from the same moment, or run `ouroblob accept-loss` to go on without them: see \
             skills/backup",
            lost.join(", ")
        ));
    }
    if !unread.is_empty() {
        problems.push(format!(
            "nobody can tell whether keys of users are lost, so no data of values is deleted: {}",
            unread.join("; ")
        ));
    }
    for closed in namespaces_closed(meta).await.map_err(failed)? {
        let name = closed.name;
        problems.push(match closed.closed_ms {
            _ if closed.is_deleting => format!(
                "the keys of the namespace {name} are being deleted: run `ouroblob forget-namespace` again if \
                 nobody does"
            ),
            Some(closed_ms) => format!(
                "the namespace {name} was given up {} ago, and nobody can use it. Nothing of it is deleted: after \
                 a day, `ouroblob forget-namespace` does that, and until then --take-back opens it again",
                ago(Duration::from_millis(now_ms.saturating_sub(closed_ms)))
            ),
            None => format!(
                "somebody has begun to give up the namespace {name}, and no program can begin to use it: run \
                 `ouroblob forget-namespace` again, or with --take-back"
            ),
        });
    }

    let nodes = join_all(nodes.into_iter().map(async |node| {
        let address = node.record.data_address;
        let answers = match address.as_str() {
            "" => None,
            address => Some(matches!(timeout(PATIENCE, TcpStream::connect(address)).await, Ok(Ok(_)))),
        };
        NodeStatus {
            id: node.id.get(),
            zone: node.record.zone,
            version: node.record.version,
            started_ms: node.record.started_ms,
            answers,
            address,
        }
    }))
    .await;
    if nodes.is_empty() {
        problems.push("no node runs".to_owned());
    }
    for node in nodes.iter().filter(|node| node.answers == Some(false)) {
        problems.push(format!("node {} doesn't answer at {} from here", node.id, node.address));
    }
    let versions: BTreeSet<_> = nodes.iter().map(|node| node.version.as_str()).collect();
    if versions.len() > 1 {
        let versions = versions.into_iter().collect::<Vec<_>>().join(", ");
        problems.push(format!("the nodes run different versions: {versions}"));
    }

    // Those that are gone for good have nothing any more
    let (mut shelves, mut away) = (Vec::new(), BTreeSet::new());
    for record in records.into_iter().filter(|record| record.state != ShelfState::Removed) {
        let (id, stats) = (record.id, stats.get(&record.id));
        let state = match (record.state, owners.get(&id), stats.map(|stats| stats.status)) {
            (ShelfState::Registered, ..) => "new",
            (ShelfState::Drained, ..) => "drained",
            (_, None, _) => "away",
            (.., Some(ShelfStatus::Failing)) => "failing",
            (ShelfState::Draining, ..) => "draining",
            (.., Some(ShelfStatus::Full)) => "full",
            _ => "online",
        };
        match state {
            "away" => {
                away.insert(id);
                problems.push(format!(
                    "no node has shelf {id}: what is on it has fewer copies until it is back, or until the compactor has copied it"
                ));
            }
            "failing" => problems.push(format!("the disk of shelf {id} fails: replace it")),
            "full" => problems.push(format!("shelf {id} is full, and takes no new data")),
            _ => {}
        }
        let zone = zones.get(id).unwrap_or(&record.shelf.zone).to_owned();
        shelves.push(ShelfOfNode {
            id: id.get(),
            uuid: record.shelf.uuid.to_string(),
            node: owners.get(&id).copied().map(NodeId::get),
            zone,
            disk: match record.shelf.disk {
                ouroblob_types::Disk::Ssd => "ssd",
                ouroblob_types::Disk::Hdd => "hdd",
            },
            device: record.shelf.device,
            serial: record.shelf.serial,
            state,
            total_bytes: stats.map_or(record.shelf.capacity_bytes, |stats| stats.total_bytes),
            free_bytes: stats.map(|stats| stats.free_bytes),
            volumes: stats.map(|stats| stats.volumes),
        });
    }

    let mut archive_frees_from_ms = None;
    for ArchiveRecord { place, uuid, is_left, is_shared, frees_from_ms, .. } in archives {
        if !is_left && frees_from_ms > 0 {
            archive_frees_from_ms = archive_frees_from_ms.max(Some(frees_from_ms));
        }
        let place = format!("{}/{}{uuid}", place.bucket, place.prefix);
        if is_left {
            problems.push(format!(
                "another cluster has taken over the archive {place}: this one only reads it. See skills/archive"
            ));
        } else if is_shared {
            problems.push(format!(
                "another cluster needs what is in the archive {place}: nothing there is deleted. See skills/archive"
            ));
        }
    }

    let zone_names: BTreeSet<_> = zones.iter().map(|(_, zone)| zone.to_owned()).collect();
    let mut counts = GroupsStatus { total: groups.len(), ..GroupsStatus::default() };
    for group in &groups {
        let lost = group.volumes().filter(|volume| away.contains(&volume.shelf)).count();
        counts.degraded += usize::from(lost > 0);
        counts.unreadable += usize::from(lost > group.parity.len());
        let is_safe = zones.is_safe(group.volumes().map(|volume| volume.shelf), group.data.len());
        counts.unsafe_without_a_zone += usize::from(!is_safe);
    }
    if counts.unreadable > 0 {
        problems.push(format!(
            "{} groups can't be read: too many of their disks are away. Bring one back",
            counts.unreadable
        ));
    }
    if unread_groups > 0 {
        problems.push(format!(
            "the records of {unread_groups} groups are damaged or of a newer version, so no shelf becomes drained: the log of the compactor names them"
        ));
    }
    // With a single one, nothing outlives it, and everybody knows
    if zone_names.len() > 1 && counts.unsafe_without_a_zone > 0 {
        let count = counts.unsafe_without_a_zone;
        problems.push(format!("the loss of one zone would make {count} groups unreadable"));
    }

    counts.held_back = found.is_some_and(|found| found.keeps_copies);
    if found.is_some_and(|found| found.clocks_apart) {
        problems.push(
            "the clocks of the machines are apart, so no lifecycle rule deletes anything: the log of the \
             compactor says which"
                .to_owned(),
        );
    }
    let copies = found.map(|found| Copies {
        checked_ms: found.checked_ms,
        chunks_short: found.chunks_short,
        chunks_not_repaired: found.chunks_failed,
        records_unread: found.records_unread,
        chunks_sharing: found.chunks_sharing,
        groups_sharing: found.groups_sharing,
        groups_waiting: found.groups_waiting,
    });
    match &copies {
        None => problems.push(
            "the compactor has never looked at all copies: nobody repairs data if it doesn't run".to_owned(),
        ),
        Some(copies) => {
            let age = Duration::from_millis(now_ms.saturating_sub(copies.checked_ms));
            if age > TOO_OLD {
                let age = ago(age);
                problems.push(format!("the compactor has last looked at all copies {age} ago: does it run?"));
            }
            for (count, what) in [
                (copies.chunks_short, "chunks have too few copies, as no other node has room"),
                (copies.chunks_not_repaired, "chunks could not be repaired: see the log of the compactor"),
                (copies.records_unread, "records can't be read, so nobody looks after their data"),
                (
                    copies.chunks_sharing,
                    "chunks have several copies on one node, and move if another has room",
                ),
                (
                    copies.groups_sharing,
                    "groups have several volumes on one node, and move if another has room",
                ),
                (
                    copies.groups_waiting,
                    "groups lack a volume or should leave a disk, and wait for one more node with room",
                ),
            ] {
                if count > 0 {
                    problems.push(format!("{count} {what}"));
                }
            }
        }
    }

    // Those that are gone for good are of no interest any more
    let checks = shelves.iter().filter_map(|shelf| checks.get(&ShelfId::new(shelf.id)));
    let sum = |count: fn(&ShelfCheck) -> u64| checks.clone().map(count).sum::<u64>();
    let check = checks.clone().map(|check| check.began_ms).min().map(|began_ms| CheckStatus {
        began_ms,
        compared: sum(|check| check.compared),
        bad: sum(ShelfCheck::bad),
        replaced: sum(|check| check.mended),
    });
    let left = sum(ShelfCheck::left);
    if left > 0 {
        problems.push(format!(
            "{left} copies are bad and could not be replaced: `ouroblob check` says on which shelves"
        ));
    }
    if let Some(age) =
        check.as_ref().map(|check| Duration::from_millis(now_ms.saturating_sub(check.began_ms)))
        && age > CHECK_TOO_OLD
    {
        let age = ago(age);
        problems.push(format!("the last daily check of a shelf began {age} ago: see `ouroblob check`"));
    }

    let used = shelves.iter().filter(|shelf| shelf.free_bytes.is_some());
    let total_bytes = used.clone().map(|shelf| shelf.total_bytes).sum();
    let free_bytes = used.filter_map(|shelf| shelf.free_bytes).sum();
    Ok(Status {
        nodes,
        shelves,
        total_bytes,
        free_bytes,
        copies,
        check,
        groups: counts,
        archive_frees_from_ms,
        zones: zone_names,
        problems,
    })
}

impl Status {
    /// Returns it for people.
    fn text(&self, now_ms: u64) -> String {
        let mut text = String::new();
        let mut tell = |line: &str| writeln!(text, "{}", line.trim_end()).expect("a string takes all");
        let working =
            self.shelves.iter().filter(|shelf| ["online", "draining"].contains(&shelf.state)).count();
        tell(&format!(
            "{} nodes, {working} of {} disks work, {} of {} free",
            self.nodes.len(),
            self.shelves.len(),
            bytes(self.free_bytes),
            bytes(self.total_bytes)
        ));

        let zone = |zone: &str| if zone.is_empty() { "-".to_owned() } else { zone.to_owned() };
        let mut nodes = vec![["NODE", "ZONE", "ADDRESS", "VERSION", "UP"].map(str::to_owned)];
        nodes.extend(self.nodes.iter().map(|node| {
            let up = Duration::from_millis(now_ms.saturating_sub(node.started_ms));
            let address = if node.address.is_empty() { "-".to_owned() } else { node.address.clone() };
            [node.id.to_string(), zone(&node.zone), address, node.version.clone(), ago(up)]
        }));
        let titles = ["SHELF", "NODE", "ZONE", "DISK", "STATE", "FREE", "SIZE", "VOLUMES", "FIRST DEVICE"];
        let mut shelves = vec![titles.map(str::to_owned)];
        shelves.extend(self.shelves.iter().map(|shelf| {
            let or_none = |value: Option<String>| value.unwrap_or_else(|| "-".to_owned());
            [
                shelf.id.to_string(),
                or_none(shelf.node.map(|node| node.to_string())),
                zone(&shelf.zone),
                shelf.disk.to_owned(),
                shelf.state.to_owned(),
                or_none(shelf.free_bytes.map(bytes)),
                bytes(shelf.total_bytes),
                or_none(shelf.volumes.map(|volumes| volumes.to_string())),
                format!("{} {}", shelf.device, shelf.serial),
            ]
        }));
        for table in [table(&nodes), table(&shelves)] {
            tell("");
            table.iter().for_each(|line| tell(line));
        }

        tell("");
        if let Some(copies) = &self.copies {
            let age = ago(Duration::from_millis(now_ms.saturating_sub(copies.checked_ms)));
            let short = copies.chunks_short + copies.chunks_not_repaired;
            let found = if short == 0 { "all had enough".to_owned() } else { format!("{short} had too few") };
            tell(&format!("Copies of chunks: {found}, {age} ago"));
        }
        if let Some(CheckStatus { began_ms, bad, replaced, .. }) = self.check {
            let age = ago(Duration::from_millis(now_ms.saturating_sub(began_ms)));
            tell(&format!(
                "Daily check: {bad} bad copies, of which {replaced} are replaced, begun {age} ago"
            ));
        }
        let GroupsStatus { total, degraded, .. } = self.groups;
        if total > 0 {
            tell(&format!("Groups of old volumes: {total}, of which {degraded} lack a disk"));
        }
        if let Some(left) = self.archive_frees_from_ms.and_then(|from| from.checked_sub(now_ms)) {
            let left = ago(Duration::from_millis(left));
            tell(&format!("Archive: nothing there is deleted for {left}, as the compactor has just started"));
        }
        if self.groups.held_back {
            tell(
                "Old data stays as copies, which take more space than groups: with these zones, a lost one would destroy a group. See `zone_safe_groups` of the compactor",
            );
        }
        if self.problems.is_empty() {
            tell("No problems found");
        } else {
            tell("Problems:");
            self.problems.iter().for_each(|problem| tell(&format!("- {problem}")));
        }
        text
    }
}

/// Returns the lines of a table whose columns are as wide as they have to be.
fn table<const N: usize>(rows: &[[String; N]]) -> Vec<String> {
    let widths: [usize; N] = std::array::from_fn(|column| {
        rows.iter().map(|row| row[column].chars().count()).max().unwrap_or_default()
    });
    let line = |row: &[String; N]| {
        let cells = row.iter().zip(widths).map(|(cell, width)| format!("{cell:<width$}"));
        cells.collect::<Vec<_>>().join("  ")
    };
    rows.iter().map(line).collect()
}

/// Returns a size with a unit, such as `1.5 TiB`.
fn bytes(bytes: u64) -> String {
    let mut size = bytes as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"] {
        if size < 1024.0 {
            return if unit == "B" { format!("{bytes} B") } else { format!("{size:.1} {unit}") };
        }
        size /= 1024.0;
    }
    format!("{size:.1} PiB")
}

/// Returns a time in its largest units, such as `3d 4h`.
fn ago(time: Duration) -> String {
    let seconds = time.as_secs();
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86_400 => format!("{}h {}m", seconds / 3600, seconds / 60 % 60),
        _ => format!("{}d {}h", seconds / 86_400, seconds / 3600 % 24),
    }
}

#[cfg(test)]
#[path = "tests/status.rs"]
mod tests;
