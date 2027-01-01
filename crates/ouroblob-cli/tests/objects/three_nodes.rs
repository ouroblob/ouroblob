use std::collections::BTreeSet;

use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Contents;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_catalog::Read;
use rustix::process::Signal;

use crate::cluster::Cluster;
use crate::stored::BUCKET;
use crate::stored::CHUNK;
use crate::stored::check;
use crate::stored::data;
use crate::stored::pieces;
use crate::stored::read_all;
use crate::stored::write;

const SIZES: [usize; 8] = [0, 1, 4096, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK, 5 * CHUNK + 12_345];

/// Returns on how many disks each chunk of an object is.
async fn copies(catalog: &OxiaCatalog, size: usize) -> Vec<usize> {
    let object = catalog.object_get(BUCKET, &size.to_string(), Read::Fresh).await.expect("Oxia works");
    let Contents::Chunks(chunks) = object.expect("it is there").contents else { panic!("it has parts") };
    let disks = |chunk: &ouroblob_catalog::Chunk| {
        chunk.offsets.iter().map(|offset| offset.shelf).collect::<BTreeSet<_>>().len()
    };
    chunks.iter().map(disks).collect()
}

#[compio::test]
async fn test_objects_on_three_nodes() {
    let Some(mut cluster) = Cluster::start(3, false).await else { return };
    let client = cluster.client().await;
    let catalog = OxiaCatalog::new(cluster.meta.clone());
    assert_eq!(client.bucket_create(BUCKET).await.expect("creates it").replicas, 3);
    for size in SIZES {
        write(&client, size).await.expect("stores it");
        client.until_copied().await;
        assert_eq!(copies(&catalog, size).await, vec![3; size.div_ceil(CHUNK)], "{size}");
    }

    // One that isn't closed is never there
    let mut writer = client.object_writer(BUCKET, "open", WriterOptions::default()).await.expect("starts");
    writer.write(data(2 * CHUNK)).await.expect("stores it");
    drop(writer);

    let upload = client.upload_create(BUCKET, "parts", UploadOptions::default()).await.expect("starts");
    let mut parts = Vec::new();
    for (number, size) in [(1, CHUNK + 5), (2, 100), (5, 2 * CHUNK)] {
        let mut writer = client.upload_writer(&upload, number).await.expect("starts");
        for piece in pieces(data(size)) {
            writer.write(piece).await.expect("stores it");
        }
        let part = writer.close(format!("etag{number}"), None).await.expect("stores it");
        parts.push((number, part.etag));
    }
    let object = client.upload_complete(&upload, &parts, "all", None, None).await.expect("completes it");
    let whole = [data(CHUNK + 5), data(100), data(2 * CHUNK)].concat();
    assert_eq!(object.size, whole.len() as u64);

    let mut names: Vec<_> = SIZES.map(|size| size.to_string()).into();
    names.push("parts".into());
    names.sort();

    // Another client finds everything, also while any one of the nodes is gone. The first
    // one crashes, and its claims stay for a while. The others stop
    for gone in [None, Some(1), Some(2), Some(3)] {
        if let Some(id) = gone {
            cluster.nodes[id - 1].signal(if id == 1 { Signal::KILL } else { Signal::TERM });
            cluster.nodes[id - 1].exit();
        }
        let client = cluster.client().await;
        let list = client.object_list(BUCKET, "", "", "", 100).await.expect("lists them");
        assert_eq!(list.objects.into_iter().map(|(name, _)| name).collect::<Vec<_>>(), names);
        for size in SIZES {
            check(&client, size).await;
        }
        let reader = client.object_reader(BUCKET, "parts", ReaderOptions::default()).await;
        assert!(read_all(reader.expect("it is there")).await.expect("reads it") == whole);
        if let Some(id) = gone {
            // Two nodes are still a majority
            write(&client, 1000 + id).await.expect("stores it");
            assert_eq!(copies(&catalog, 1000 + id).await, [2]);
            client.object_delete(BUCKET, &(1000 + id).to_string(), None).await.expect("deletes it");
            cluster.nodes[id - 1] = cluster.start_node(id);
            cluster.nodes[id - 1].wait_for("the node runs");
            cluster.until_writable(3).await;
        }
    }
}
