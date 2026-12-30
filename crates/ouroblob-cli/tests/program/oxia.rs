//! They need Docker, for an Oxia server.

use std::path::Path;

use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use ouroblob_shelf::FileSystem;
use ouroblob_test_oxia::address;
use rustix::process::Signal;

use crate::process::Node;

/// Starts a node that needs no mounted disks.
fn start(id: u64, dir: &Path) -> Node {
    start_with(id, dir, "allow_unmounted = true")
}

/// Starts a node, in the only namespace of a standalone server.
fn start_with(id: u64, dir: &Path, more: &str) -> Node {
    let oxia = format!("{{ address = \"{}\", namespace = \"default\" }}", address());
    Node::start(&format!("id = {id}\noxia = {oxia}\ndir = {dir:?}\n{more}\n"))
}

/// Which of the keys are in Oxia.
async fn present<const N: usize>(client: &OxiaClient, keys: [&str; N]) -> [bool; N] {
    let mut present = [false; N];
    for (key, present) in keys.iter().zip(&mut present) {
        *present = match client.get(*key).await {
            Ok(_) => true,
            Err(OxiaError::KeyNotFound) => false,
            Err(error) => panic!("{error}"),
        };
    }
    present
}

/// The id of the shelf that a node opens next.
fn opened(node: &Node, dir: &str) -> u64 {
    let opened = node.wait_for("opened the shelf");
    assert!(opened.contains(dir), "{opened}");
    opened.rsplit_once("shelf=").expect("the id").1.parse().expect("a number")
}

/// The only test with a shelf, as the disk can be that of one node at a time.
#[compio::test]
async fn test_a_disk_keeps_its_id_and_is_free_after_a_clean_stop() {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    let uuid = match FileSystem::of(temp.path()).await {
        Ok(found) => found.uuid,
        // As in some containers
        Err(error) => return eprintln!("skipped: {error}"),
    };
    let client = OxiaClient::builder().service_address(address()).build().await.expect("connects");
    std::fs::create_dir(temp.path().join("disk1")).expect("creates it");

    let mut last = None;
    for _ in 0..2 {
        let mut node = start(1, temp.path());
        let id = opened(&node, "disk1");
        assert_eq!(*last.get_or_insert(id), id);
        node.wait_for("the node runs");

        let (disk, shelf) = (format!("shelf:{uuid}"), format!("shelf:online:{id:020}"));
        let keys = [disk.as_str(), "node:online:00000000000000000001", shelf.as_str()];
        assert_eq!(present(&client, keys).await, [true, true, true]);
        node.signal(Signal::TERM);
        assert_eq!(node.exit().code(), Some(0));
        assert_eq!(present(&client, keys).await, [true, false, false]);
    }

    // It can also move while a node runs, and that must let go of it for that
    let node = start(1, temp.path());
    assert_eq!(Some(opened(&node, "disk1")), last);
    std::fs::rename(temp.path().join("disk1"), temp.path().join("disk2")).expect("moves it");
    node.wait_for("gone");
    assert_eq!(Some(opened(&node, "disk2")), last);
}

#[test]
fn test_a_directory_without_a_disk_is_left_alone() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let node = start_with(3, temp.path(), "");
    node.wait_for("it is empty");
    node.wait_for("the node runs");
    let dir = temp.path().join("disk1");
    std::fs::create_dir(&dir).expect("creates it");
    node.wait_for("disk1 is not a mount point. Is its disk mounted?");
    assert_eq!(std::fs::read_dir(dir).expect("lists it").count(), 0);
}

#[test]
fn test_after_a_crash_a_node_waits_until_its_session_has_ended() {
    let mut node = start(2, Path::new("/missing"));
    node.wait_for("the node runs");
    node.signal(Signal::KILL);
    node.exit();

    let node = start(2, Path::new("/missing"));
    node.wait_for("another process runs as node 2");
    node.wait_for("the node runs");
}

#[test]
fn test_two_nodes_with_the_same_id() {
    let first = start(4, Path::new("/missing"));
    first.wait_for("the node runs");
    let mut second = start(4, Path::new("/missing"));
    second.wait_for("another process runs as node 4");
    let mut stopped = start(4, Path::new("/missing"));
    stopped.wait_for("another process runs as node 4");
    stopped.signal(Signal::TERM);
    assert_eq!(stopped.exit().code(), Some(0));

    // It has told once why it waits, and then why it ends
    let last = second.wait_for("");
    assert_eq!(last, "ouroblob: another process runs as node 4");
    assert_eq!(second.exit().code(), Some(1));
}

#[compio::test]
async fn test_a_closed_terminal_leaves_no_claim() {
    let client = OxiaClient::builder().service_address(address()).build().await.expect("connects");
    let mut node = start(5, Path::new("/missing"));
    node.wait_for("the node runs");
    let keys = ["node:online:00000000000000000005"];
    assert_eq!(present(&client, keys).await, [true]);
    node.signal(Signal::HUP);
    node.wait_for("stop, as a signal says");
    // Both the shell and the kernel can send one
    node.signal(Signal::HUP);
    assert_eq!(node.exit().code(), Some(0));
    assert_eq!(present(&client, keys).await, [false]);
}
