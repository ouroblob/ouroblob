use std::io;

use compio::fs::File;
use compio::io::AsyncWriteAtExt;
use ouroblob_node::NodeOptions;
use ouroblob_types::Disk;
use ouroblob_types::NodeId;
use ouroblob_types::Uuid;

/// Puts the disk of that kind and with that UUID at `dir`, such as
/// `/ouroblob/disk1`, with all it had when it was unplugged. It stays there also
/// after a power cut. A node finds its UUID and kind in a file next to the directory.
///
/// # Errors
///
/// When the simulated disk fails, or there is something in `dir`.
pub async fn plug(dir: &str, uuid: u128, disk: Disk) -> io::Result<()> {
    let away = format!("/unplugged/{uuid}");
    compio::fs::create_dir_all("/unplugged").await?;
    compio::fs::create_dir_all(dir).await?;
    if compio::fs::metadata(&away).await.is_ok() {
        compio::fs::remove_dir(dir).await?;
        compio::fs::rename(away, dir).await?;
    }
    tell(dir, uuid, if disk == Disk::Hdd { "hdd" } else { "ssd" }).await
}

/// Puts another disk at `dir`, which must be empty. No node can use it, as nobody
/// knows what kind of disk it is.
///
/// # Errors
///
/// When the simulated disk fails.
pub async fn plug_unknown(dir: &str, uuid: u128) -> io::Result<()> {
    tell(dir, uuid, "unknown").await
}

/// Writes what a node finds out about the disk at `dir`.
async fn tell(dir: &str, uuid: u128, kind: &str) -> io::Result<()> {
    let mut file = File::create(format!("{dir}.uuid")).await?;
    file.write_all_at(format!("{} {kind}", Uuid::from_u128(uuid)), 0).await.0?;
    file.sync_all().await?;
    sync_names().await
}

/// Takes the disk with that UUID away from `dir`, which is an empty directory then.
///
/// # Errors
///
/// When the simulated disk fails.
pub async fn unplug(dir: &str, uuid: u128) -> io::Result<()> {
    compio::fs::remove_file(format!("{dir}.uuid")).await?;
    compio::fs::rename(dir, format!("/unplugged/{uuid}")).await?;
    compio::fs::create_dir(dir).await?;
    sync_names().await
}

/// Makes it durable which disks are there.
async fn sync_names() -> io::Result<()> {
    for dir in ["/ouroblob", "/unplugged", "/"] {
        File::open(dir).await?.sync_all().await?;
    }
    Ok(())
}

/// The options of a node that has all disks at `/ouroblob`.
pub fn node_options(id: u64) -> NodeOptions {
    NodeOptions {
        id: NodeId::new(id),
        zone: "a".into(),
        data_address: String::new(),
        replica_address: String::new(),
        dir: "/ouroblob".into(),
        allow_unmounted: false,
    }
}
