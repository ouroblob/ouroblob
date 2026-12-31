//! What `ouroblob status` says about copies, with nodes that are processes of the program. They
//! need Docker, for an Oxia server.

#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../objects/cluster.rs"]
mod cluster;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../program/process.rs"]
mod process;
#[allow(dead_code, reason = "not all of it is used here")]
#[path = "../objects/stored.rs"]
mod stored;

use std::path::Path;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_metrics::Page;
use rustix::process::Signal;
use serde_json::Value;

use crate::cluster::Cluster;
use crate::process::program;
use crate::stored::BUCKET;
use crate::stored::CHUNK;
use crate::stored::check;
use crate::stored::write;

const SECOND: Duration = Duration::from_secs(1);
/// Of these, the last one has two chunks.
const SIZES: [usize; 5] = [1, 1000, 70_000, 1 << 20, CHUNK + 1];
const CHUNKS: u64 = 6;

/// Runs `ouroblob status`, and returns what it says to programs and to people.
fn status(config: &Path) -> (Value, String) {
    let run = |more: &[&str]| {
        let output = program().arg("status").arg(config).args(more).output().expect("runs it");
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).expect("text")
    };
    (serde_json::from_str(&run(&["--json"])).expect("it is JSON"), run(&[]))
}

/// Each chunk has a copy on each of three nodes. So all lack one while a node is gone.
#[compio::test]
async fn test_the_status_says_how_many_chunks_have_too_few_copies() {
    let Some(mut cluster) = Cluster::start(3, false).await else { return };
    let client = cluster.client().await;
    client.bucket_create(BUCKET).await.expect("creates it");
    for size in SIZES {
        write(&client, size).await.expect("stores it");
    }
    let dir = tempfile::tempdir().expect("a temporary directory");
    let config = dir.path().join("any.toml");
    let oxia = ouroblob_test_oxia::address();
    std::fs::write(&config, format!("oxia = {{ address = \"{oxia}\", namespace = \"default\" }}\n"))
        .expect("writes it");
    assert_eq!(status(&config).0["copies"], Value::Null, "nobody has looked yet");

    let options = CompactorOptions {
        interval: SECOND / 2,
        max_write_time: SECOND,
        repair_interval: SECOND,
        repair_after: 3 * SECOND,
        settle_time: 3 * SECOND,
        ..CompactorOptions::default()
    };
    let nodes = GrpcNodes::new(cluster.meta.clone()).with_trust(cluster.trust());
    let catalog = OxiaCatalog::new(cluster.meta.clone());
    let compactor = Compactor::new(catalog, cluster.meta.clone(), nodes, options);
    let compactor = Rc::new(compactor.expect("the times are right"));
    let worker = compactor.clone();
    let _work = spawn(async move {
        let _ = worker.run().await;
    });

    let until = async |short: u64| {
        let end = Instant::now() + 90 * SECOND;
        loop {
            sleep(SECOND).await;
            let (json, text) = status(&config);
            let copies = &json["copies"];
            if copies["chunks_short"] == short {
                assert_eq!(
                    (&copies["chunks_not_repaired"], &copies["records_unread"]),
                    (&0.into(), &0.into())
                );
                break text;
            }
            assert!(Instant::now() < end, "{short} chunks have too few copies, but it says\n{json:#}");
        }
    };
    let shows = |short: u64| {
        let mut page = Page::default();
        compactor.metrics(&mut page);
        let (page, line) = (page.into_text(), format!("ouroblob_chunks_short {short}"));
        assert!(page.lines().any(|found| found == line), "{line} is not in\n{page}");
    };
    // Also after all of them are old enough to be looked at
    sleep(options.settle_time).await;
    let text = until(0).await;
    assert!(text.contains("all had enough") && text.contains("No problems found"), "{text}");
    shows(0);

    cluster.nodes[2].signal(Signal::KILL);
    cluster.nodes[2].exit();
    let text = until(CHUNKS).await;
    assert!(text.contains(&format!("Copies of chunks: {CHUNKS} had too few")), "{text}");
    assert!(text.contains(&format!("- {CHUNKS} chunks have too few copies")), "{text}");
    shows(CHUNKS);

    cluster.nodes[2] = cluster.start_node(3);
    let text = until(0).await;
    assert!(text.contains("all had enough"), "{text}");
    shows(0);
    for size in SIZES {
        check(&client, size).await;
    }
}
