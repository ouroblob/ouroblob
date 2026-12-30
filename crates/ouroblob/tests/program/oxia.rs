//! These need an Oxia server that no other run has used: `just oxia-test`.

use std::env;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use ouroblob_shelf::FileSystem;
use rustix::process::Signal;

use crate::process::Node;

fn address() -> String {
    env::var("OUROBLOB_TEST_OXIA").expect("OUROBLOB_TEST_OXIA is the address of a server")
}

/// Starts a node, in the only namespace of a standalone server.
fn start(id: u64, shelves: &str) -> Node {
    let oxia = format!("{{ address = \"{}\", namespace = \"default\" }}", address());
    Node::start(&format!("id = {id}\noxia = {oxia}\nshelves = [{shelves}]\n"))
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

/// The only test with a shelf, as the disk can be that of one node at a time.
#[compio::test]
#[ignore = "needs an Oxia server"]
async fn test_a_disk_keeps_its_id_and_is_free_after_a_clean_stop() {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    let uuid = match FileSystem::of(temp.path()).await {
        Ok(found) => found.uuid,
        // As in some containers
        Err(error) => return eprintln!("skipped: {error}"),
    };
    let client = OxiaClient::builder().service_address(address()).build().await.expect("connects");
    let shelf = |dir: &Path| format!("{{ dir = \"{}\", disk = \"ssd\" }}", dir.display());

    let mut last = None;
    for _ in 0..2 {
        let mut node = start(1, &shelf(temp.path()));
        let opened = node.wait_for("opened the shelf");
        let id = opened.rsplit_once("shelf=").expect("the id").1.parse::<u64>().expect("a number");
        assert_eq!(*last.get_or_insert(id), id);
        node.wait_for("the node runs");

        let (disk, shelf) = (format!("shelf:{uuid}"), format!("shelf:online:{id:020}"));
        let keys = [disk.as_str(), "node:online:00000000000000000001", shelf.as_str()];
        assert_eq!(present(&client, keys).await, [true, true, true]);
        node.signal(Signal::TERM);
        assert_eq!(node.exit().code(), Some(0));
        assert_eq!(present(&client, keys).await, [true, false, false]);
    }
}

#[test]
#[ignore = "needs an Oxia server"]
fn test_after_a_crash_a_node_is_refused_until_its_session_has_ended() {
    let mut node = start(2, "");
    node.wait_for("the node runs");
    node.signal(Signal::KILL);
    node.exit();

    let crashed = Instant::now();
    let mut refused = 0;
    loop {
        let mut node = start(2, "");
        let line = node.wait_for("node");
        if line.contains("the node runs") {
            break;
        }
        assert!(line.contains("another process runs as node 2"), "{line}");
        assert_eq!(node.exit().code(), Some(1));
        refused += 1;
        assert!(crashed.elapsed() < Duration::from_secs(60), "the session didn't end");
        std::thread::sleep(Duration::from_millis(500));
    }
    assert!(refused > 0);
}
