//! Old data goes into an archive, from nodes that are processes of the program `ouroblob`, and a
//! gateway reads it there. They need Docker, for an Oxia server.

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

use std::net::Ipv4Addr;
use std::time::Duration;
use std::time::Instant;

use ouroblob::objects::ReaderOptions;
use ouroblob_archive::Bucket;
use ouroblob_archive::BucketOptions;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_compactor::ArchiveOptions;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_test_bucket::TestBucket;
use ouroblob_test_oxia::address;
use rustix::process::Signal;

use crate::cluster::Cluster;
use crate::process::Node;
use crate::stored::BUCKET;
use crate::stored::check;
use crate::stored::data;
use crate::stored::read_all;
use crate::stored::write;

const NODES: usize = 3;
const SECOND: Duration = Duration::from_secs(1);
const MIB: usize = 1 << 20;

/// Returns the size of all volumes on the disks, but for the trash.
fn stored_bytes(cluster: &Cluster) -> u64 {
    let volumes = (1..=NODES).map(|id| cluster.node_dir(id).join("disk1/volumes"));
    let files = volumes.flat_map(|dir| std::fs::read_dir(dir).expect("lists it"));
    files.map(|file| file.expect("reads it").metadata().expect("it stays").len()).sum()
}

#[compio::test]
async fn test_old_data_goes_into_the_archive_and_a_gateway_reads_it_there() {
    let Some(mut cluster) = Cluster::start(NODES, false).await else { return };
    let client = cluster.client().await;
    client.bucket_create(BUCKET).await.expect("creates it");
    // Some have two chunks
    let sizes: Vec<_> = (1..=6).map(|index| index * 2 * MIB + index).collect();
    for size in &sizes {
        write(&client, *size).await.expect("stores it");
    }
    // A node closes its volumes when it stops
    for id in 1..=NODES {
        cluster.nodes[id - 1].signal(Signal::TERM);
        cluster.nodes[id - 1].exit();
        cluster.nodes[id - 1] = cluster.start_node(id);
    }
    cluster.until_writable(NODES).await;
    let before = stored_bytes(&cluster);

    let server = TestBucket::start((Ipv4Addr::LOCALHOST, 0).into()).await.expect("starts");
    let endpoint = format!("http://{}", server.address());
    let bucket = BucketOptions::new(&endpoint, "cold", "key", "secret");
    let options = CompactorOptions {
        max_write_time: 5 * SECOND,
        min_age: 10 * SECOND,
        delete_delay: SECOND,
        look_again: SECOND,
        repair_interval: SECOND,
        settle_time: 3 * SECOND,
        max_rate: 10 << 30,
        ..CompactorOptions::default()
    };
    compio::time::sleep(options.min_age).await;
    let catalog = OxiaCatalog::new(cluster.meta.clone());
    let nodes = GrpcNodes::new(cluster.meta.clone()).with_trust(cluster.trust());
    let archive = ArchiveOptions {
        bucket: bucket.clone(),
        prefix: "a/".to_owned(),
        after: Some(SECOND),
        volume: 12 * MIB as u64,
        keep: Duration::ZERO,
        watch: SECOND,
        wait: 6 * SECOND,
    };
    let compactor = Compactor::new(catalog, cluster.meta.clone(), nodes, options);
    let compactor =
        compactor.expect("the times are right").with_archive(archive).await.expect("they are right");
    let end = Instant::now() + 90 * SECOND;
    // What fills no volume of the archive stays
    while stored_bytes(&cluster) > before / 2 {
        assert!(Instant::now() < end, "it takes too long");
        compactor.archive_round().await.expect("works");
        compactor.round().await.expect("works");
        compio::time::sleep(SECOND / 2).await;
    }

    // Whoever has no key for it can't read it
    let mut missing = 0;
    for size in &sizes {
        let reader = client.object_reader(BUCKET, &size.to_string(), ReaderOptions::default()).await;
        match read_all(reader.expect("it is there")).await {
            Ok(found) => assert!(found == data(*size)),
            Err(error) => {
                assert!(error.to_string().contains("no key"), "{error}");
                missing += 1;
            }
        }
    }
    assert!(missing > 0);
    let client = client.with_archive(bucket, "a/").await.expect("the options are right");
    for size in &sizes {
        check(&client, *size).await;
    }

    // A gateway finds it with its config
    let listen = std::net::TcpListener::bind("127.0.0.2:0").and_then(|listener| listener.local_addr());
    let listen = listen.expect("a free port");
    let gateway = Node::start_gateway(&format!(
        "oxia = {{ address = \"{}\", namespace = \"default\" }}\n\
         [archive]\nendpoint = \"{endpoint}\"\nbucket = \"cold\"\nprefix = \"a/\"\n\
         access_key = \"key\"\nsecret_key = \"secret\"\n\
         [gateway]\nlisten = \"{listen}\"\n[[gateway.keys]]\naccess_key = \"me\"\nsecret_key = \"mine\"\n",
        address()
    ));
    gateway.wait_for("the gateway runs");
    let gateway = Bucket::new(BucketOptions::new(format!("http://{listen}"), BUCKET, "me", "mine")).await;
    let gateway = gateway.expect("the options are right");
    for size in &sizes {
        let found = gateway.read(&size.to_string(), 0..*size as u64).await.expect("reads it");
        assert!(found == data(*size), "{size}");
    }
}
