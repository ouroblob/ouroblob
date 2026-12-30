use std::io;

use compio::fs::File;
use compio::io::AsyncWriteAtExt;
use ouroblob_node::NodeOptions;
use ouroblob_node::ShelfOptions;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::Uuid;

/// Puts the disk of that kind and with that UUID at `dir`, such as `/disk1`, where
/// it stays also after a power cut. A node finds both in a file next to the
/// directory.
///
/// # Errors
///
/// When the simulated disk fails.
pub async fn plug(dir: &str, uuid: u128, disk: Disk) -> io::Result<()> {
    let kind = if disk == Disk::Hdd { " hdd" } else { "" };
    let mut file = File::create(format!("{dir}.uuid")).await?;
    file.write_all_at(format!("{}{kind}", Uuid::from_u128(uuid)), 0).await.0?;
    file.sync_all().await?;
    File::open("/").await?.sync_all().await
}

/// Takes the disk at `dir` away, until it is plugged in again.
///
/// # Errors
///
/// When the simulated disk fails.
pub async fn unplug(dir: &str) -> io::Result<()> {
    compio::fs::remove_file(format!("{dir}.uuid")).await?;
    File::open("/").await?.sync_all().await
}

/// The options of a node that has these directories as shelves.
pub fn node_options(id: u64, shelves: &[(&str, Disk)]) -> NodeOptions {
    let shelf = |(dir, disk): &(&str, Disk)| ShelfOptions { dir: dir.into(), disk: *disk };
    NodeOptions { id: NodeId::new(id), zone: "a".into(), shelves: shelves.iter().map(shelf).collect() }
}
