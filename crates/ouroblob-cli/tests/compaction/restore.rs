use std::time::Duration;

use ouroblob_catalog::Groups;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_test_oxia::DiskServer;
use rustix::process::Signal;

use crate::cluster::Cluster;
use crate::stored::BUCKET;
use crate::stored::check;
use crate::stored::write;

const NODES: usize = 6;
const SECOND: Duration = Duration::from_secs(1);
const MIB: usize = 1 << 20;

/// Packs all old data into groups, and deletes nothing for a while. Returns how many it has made.
async fn pack(cluster: &Cluster) -> u64 {
    let options = CompactorOptions {
        // Enough for a machine with much else to do
        max_write_time: 20 * SECOND,
        min_age: 40 * SECOND,
        delete_delay: 600 * SECOND,
        look_again: SECOND,
        group_volume: 16 * MIB as u64,
        max_rate: 10 << 30,
        ..CompactorOptions::default()
    };
    compio::time::sleep(options.min_age).await;
    let catalog = OxiaCatalog::new(cluster.meta.clone());
    let nodes = GrpcNodes::new(cluster.meta.clone()).with_trust(cluster.trust());
    let compactor =
        Compactor::new(catalog, cluster.meta.clone(), nodes, options).expect("the times are right");
    let mut groups = 0;
    for _ in 0..10 {
        let numbers = compactor.round().await.expect("Oxia works");
        eprintln!("{numbers}");
        assert_eq!((numbers.volumes_freed, numbers.problems), (0, 0));
        groups += numbers.groups_made;
        compio::time::sleep(SECOND).await;
    }
    groups
}

#[compio::test]
async fn test_an_older_disk_of_oxia_finds_all_objects_that_it_knows() {
    // So that a failure says what the problem was
    _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let mut oxia = DiskServer::start();
    let Some(mut cluster) = Cluster::start_with(NODES, false, oxia.address()).await else { return };
    let client = cluster.client().await;
    client.bucket_create(BUCKET).await.expect("creates it");
    let sizes: Vec<_> = (1..=32).map(|index| 5 * MIB + index).collect();
    let (before, after) = sizes.split_at(16);
    for size in before {
        write(&client, *size).await.expect("stores it");
    }
    let snapshot = oxia.snapshot();

    for size in after {
        write(&client, *size).await.expect("stores it");
    }
    for size in &before[..4] {
        client.object_delete(BUCKET, &size.to_string(), None).await.expect("deletes it");
    }
    // A node closes its volumes when it stops
    for id in 1..=NODES {
        cluster.nodes[id - 1].signal(Signal::TERM);
        cluster.nodes[id - 1].exit();
        cluster.nodes[id - 1] = cluster.start_node(id);
    }
    cluster.until_writable(NODES).await;
    assert!(pack(&cluster).await > 0);

    drop(client);
    cluster.restart(|| oxia.restore(&snapshot)).await;
    let client = cluster.client().await;
    let groups = OxiaCatalog::new(cluster.meta.clone()).group_list().await.expect("Oxia works");
    assert!(groups.is_empty(), "they are newer");
    // Before anything is moved again, and after
    for is_packed in [false, true] {
        for size in before {
            check(&client, *size).await;
        }
        for size in after {
            assert!(client.object_head(BUCKET, &size.to_string()).await.is_err(), "it is newer");
        }
        if !is_packed {
            assert!(pack(&cluster).await > 0);
        }
    }
    write(&client, 77).await.expect("stores it");
    check(&client, 77).await;
}
