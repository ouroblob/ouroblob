use std::thread;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::Runtime;
use ouroblob::objects::OxiaClient;
use ouroblob::objects::ReaderOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Condition;
use ouroblob_catalog::Contents;
use ouroblob_catalog::Groups;
use ouroblob_catalog::NewObject;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_catalog::Read;
use ouroblob_compactor::Compactor;
use ouroblob_compactor::CompactorOptions;
use ouroblob_compactor::GrpcNodes;
use ouroblob_compactor::Numbers;
use ouroblob_meta::Cluster as _;
use ouroblob_meta::OxiaMeta;
use ouroblob_types::Offset;
use ouroblob_types::ShelfId;
use rustix::process::Signal;

use crate::cluster::Cluster;
use crate::stored::BUCKET;
use crate::stored::check;
use crate::stored::read_all;
use crate::stored::write;

const NODES: usize = 7;
const SECOND: Duration = Duration::from_secs(1);
const MIB: usize = 1 << 20;

type RealCompactor = Compactor<OxiaCatalog, OxiaMeta, GrpcNodes<OxiaMeta>>;

/// Returns the size of all volumes on the disks, but for the trash.
fn stored_bytes(cluster: &Cluster) -> u64 {
    let volumes = (1..=NODES).map(|id| cluster.node_dir(id).join("disk1/volumes"));
    let files = volumes.flat_map(|dir| std::fs::read_dir(dir).expect("lists it"));
    files.map(|file| file.expect("reads it").metadata().expect("it stays").len()).sum()
}

/// Returns where the chunks of an object are.
async fn offsets(catalog: &OxiaCatalog, size: usize) -> Vec<Vec<Offset>> {
    let object = catalog.object_get(BUCKET, &size.to_string(), Read::Fresh).await.expect("Oxia works");
    let Contents::Chunks(chunks) = object.expect("it is there").contents else { panic!("it has parts") };
    chunks.into_iter().map(|chunk| chunk.offsets).collect()
}

/// Checks that what is restored from the group of a lost shelf isn't given to an object
/// whose chunk was another one at the same place.
async fn check_other_chunk(client: &OxiaClient, catalog: &OxiaCatalog, lost: ShelfId) {
    let objects = catalog.object_list(BUCKET, "", "", "", usize::MAX).await.expect("Oxia works").objects;
    let chunks = objects.into_iter().filter_map(|(_, object)| match object.contents {
        Contents::Chunks(chunks) => Some(chunks),
        Contents::Parts { .. } => None,
    });
    let chunk = chunks.flatten().find(|chunk| chunk.offsets.iter().all(|offset| offset.shelf == lost));
    let mut chunk = chunk.expect("the shelf had one that is in a group");
    chunk.crc32c ^= 1;
    let object = NewObject { size: chunk.length, chunks: vec![chunk], ..NewObject::default() };
    catalog.object_commit(BUCKET, "other", object, Condition::None).await.expect("Oxia works");
    let reader = client.object_reader(BUCKET, "other", ReaderOptions::default()).await.expect("it is there");
    assert!(read_all(reader).await.is_err(), "its chunk is gone");
    client.object_delete(BUCKET, "other", None).await.expect("Oxia works");
}

/// Makes rounds until it is done.
async fn rounds_until(compactor: &RealCompactor, mut done: impl AsyncFnMut(&Numbers) -> bool) {
    let end = Instant::now() + 90 * SECOND;
    loop {
        let numbers = compactor.round().await.expect("Oxia works");
        eprintln!("{numbers}");
        if done(&numbers).await {
            return;
        }
        assert!(Instant::now() < end, "it takes too long");
        compio::time::sleep(SECOND / 2).await;
    }
}

/// It runs with half of the stack of other tests, so that there is room left.
#[test]
fn test_old_data_takes_less_space_and_survives_a_lost_node() {
    let test = || Runtime::new().expect("starts").block_on(takes_less_space_and_survives_a_lost_node());
    let thread = thread::Builder::new().stack_size(1 << 20).spawn(test).expect("starts");
    thread.join().expect("the test passes");
}

async fn takes_less_space_and_survives_a_lost_node() {
    let Some(mut cluster) = Cluster::start(NODES, true).await else { return };
    let client = cluster.client().await;
    let catalog = OxiaCatalog::new(cluster.meta.clone());
    client.bucket_create(BUCKET).await.expect("creates it");
    let sizes: Vec<_> = (1..=24).map(|index| 5 * MIB + index).collect();
    for size in &sizes {
        write(&client, *size).await.expect("stores it");
    }
    let (kept, deleted) = sizes.split_at(16);
    for size in deleted {
        client.object_delete(BUCKET, &size.to_string(), None).await.expect("deletes it");
    }
    // A node closes its volumes when it stops
    for id in 1..=NODES {
        cluster.nodes[id - 1].signal(Signal::TERM);
        cluster.nodes[id - 1].exit();
        cluster.nodes[id - 1] = cluster.start_node(id);
    }
    cluster.until_writable(NODES).await;
    let before = stored_bytes(&cluster);
    assert!(before > 3 * 24 * 5 * MIB as u64, "{before}");

    let options = CompactorOptions {
        // Enough for a machine with much else to do
        max_write_time: 20 * SECOND,
        min_age: 40 * SECOND,
        delete_delay: SECOND,
        look_again: SECOND,
        repair_interval: SECOND,
        repair_after: 3 * SECOND,
        settle_time: 3 * SECOND,
        group_volume: 16 * MIB as u64,
        max_rate: 10 << 30,
        repair_rate: 10 << 30,
        ..CompactorOptions::default()
    };
    compio::time::sleep(options.min_age).await;
    let nodes = GrpcNodes::new(cluster.meta.clone()).with_trust(cluster.trust());
    let compactor =
        Compactor::new(catalog.clone(), cluster.meta.clone(), nodes, options).expect("the times are right");
    // It was 4.5 times the data. Four parts of data and two of parity take half more than the
    // data. What does not fill a second group stays as three copies, in volumes of which up to
    // half isn't used: three quarters of the data at 1.5, and one quarter at 6
    let data = 16 * 5 * MIB as u64;
    let is_small = async |_: &Numbers| stored_bytes(&cluster) < data * 3;
    rounds_until(&compactor, is_small).await;
    eprintln!("{} MiB instead of {} MiB", stored_bytes(&cluster) >> 20, before >> 20);
    for size in kept {
        check(&client, *size).await;
    }
    let groups = catalog.group_list().await.expect("Oxia works");
    assert!(!groups.is_empty());

    // One disk is gone for good
    let lost = groups[0].data[0].shelf;
    let owner = cluster.meta.shelf_list().await.expect("Oxia works").into_iter().find(|(id, _)| *id == lost);
    let gone = usize::try_from(owner.expect("a node has it").1.get()).expect("it is small") - 1;
    cluster.nodes[gone].signal(Signal::KILL);
    cluster.nodes[gone].exit();
    // Its data can be read before anything else is done
    for size in kept {
        check(&client, *size).await;
    }
    check_other_chunk(&client, &catalog, lost).await;
    let is_restored = async |_: &Numbers| {
        for size in kept {
            if offsets(&catalog, *size).await.iter().flatten().any(|offset| offset.shelf == lost) {
                return false;
            }
        }
        true
    };
    rounds_until(&compactor, is_restored).await;
    for size in kept {
        check(&client, *size).await;
    }
}
