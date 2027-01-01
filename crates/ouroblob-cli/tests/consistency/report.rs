//! What everything looks like when the test fails, as the processes go their own ways and it
//! can't be done again.

use std::fs;
use std::future::poll_fn;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::path::Path;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use compio::time::timeout;
use ouroblob::objects::Client;
use ouroblob::objects::ReaderOptions;
use ouroblob_catalog::Catalog;
use ouroblob_catalog::Chunk;
use ouroblob_catalog::Contents;
use ouroblob_catalog::ObjectRecord;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_catalog::Read;
use ouroblob_meta::Cluster;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_s3::S3Clients;

use crate::Cluster as Processes;
use crate::NODES;
use crate::proxy::Network;

/// How long to wait for each answer.
const PATIENCE: Duration = Duration::from_secs(20);

/// Does some work, and if that panics, reports before the panic goes on.
pub async fn or_report<T>(work: impl Future<Output = T>, report: impl AsyncFnOnce()) -> T {
    let mut work = pin!(work);
    let result = poll_fn(|cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
        Ok(Poll::Pending) => Poll::Pending,
        Ok(Poll::Ready(result)) => Poll::Ready(Ok(result)),
        Err(panic) => Poll::Ready(Err(panic)),
    });
    match result.await {
        Ok(result) => result,
        Err(panic) => {
            report().await;
            resume_unwind(panic)
        }
    }
}

/// Prints how the processes are, what the gateways have said last, and where the objects are
/// whose names start with `prefix`.
pub async fn print(cluster: &Processes, clients: &S3Clients, prefix: &str) {
    let Processes { nodes, gateways, dir, .. } = cluster;
    eprintln!("\n=== The processes");
    for process in cluster.all() {
        let ended = process.process.borrow_mut().ended();
        let state = ended.map_or_else(|| "runs".to_owned(), |status| format!("has ended: {status}"));
        let networks =
            [process.oxia.as_ref(), process.data.as_ref()].map(|proxy| proxy.map(|proxy| proxy.get()));
        let ends = process.ends.borrow();
        eprintln!(
            "{} {state}, started {:?} ago, networks to Oxia and to it {networks:?}. Before: {:#?}",
            process.name,
            process.since.get().elapsed(),
            &ends[ends.len().saturating_sub(3)..]
        );
    }

    eprintln!("\n=== The last answers");
    let answers = clients.answers.borrow().clone();
    for number in 0..gateways.len() {
        let of = format!(" gateway {number}: ");
        let all: Vec<_> = answers.iter().filter(|answer| answer.contains(&of)).collect();
        let good = all.iter().rposition(|answer| answer.contains(": 200 "));
        eprintln!("The last good one of gateway {number}: {:?}", good.map(|index| all[index]));
        all[all.len().saturating_sub(12)..].iter().for_each(|answer| eprintln!("  {answer}"));
    }

    // Straight from Oxia and the nodes, without a gateway
    eprintln!("\n=== The objects");
    nodes.iter().filter_map(|node| node.data.as_ref()).for_each(|data| data.set(Network::Works));
    let options =
        OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(ouroblob_test_oxia::address()) };
    match timeout(PATIENCE, OxiaMeta::connect(options)).await {
        Ok(Ok(meta)) => objects(dir.path(), &meta, &clients.bucket, prefix).await,
        failed => eprintln!("can't reach Oxia: {:?}", failed.map(|result| result.map(|_| ()))),
    }

    eprintln!("\n=== The last logs");
    for process in cluster.all() {
        eprintln!("--- {}", process.name);
        let process = process.process.borrow();
        let lines = process.lines();
        lines[lines.len().saturating_sub(40)..].iter().for_each(|line| eprintln!("{line}"));
    }
}

async fn objects(dir: &Path, meta: &OxiaMeta, bucket: &str, prefix: &str) {
    eprintln!("nodes: {:?}\nshelves: {:?}", meta.node_list().await, meta.shelf_list().await);
    let catalog = OxiaCatalog::new(meta.clone());
    let client = Client::new(OxiaCatalog::new(meta.clone()), meta.clone(), "");
    let page = match catalog.object_list(bucket, prefix, "", "", 100).await {
        Ok(page) => page,
        Err(error) => return eprintln!("can't list them: {error}"),
    };
    for (name, object) in page.objects {
        let read = async {
            let mut reader = client.object_reader(bucket, &name, ReaderOptions::default()).await?;
            let mut length = 0;
            while let Some(piece) = reader.read().await? {
                length += piece.len() as u64;
            }
            Ok::<_, ouroblob::objects::Error>(length)
        };
        let read = timeout(PATIENCE, read).await;
        let is_whole = matches!(read, Ok(Ok(length)) if length == object.size);
        eprintln!("{name}: etag {}, {} bytes. Reading it gives {read:?}", object.etag, object.size);
        if !is_whole {
            chunks(dir, meta, &catalog, &object).await;
        }
    }
}

/// Prints where each copy should be, and whether the file there is long enough.
async fn chunks(dir: &Path, meta: &OxiaMeta, catalog: &OxiaCatalog, object: &ObjectRecord) {
    let mut all: Vec<(String, Vec<Chunk>)> = Vec::new();
    match &object.contents {
        Contents::Chunks(chunks) => all.push((String::new(), chunks.clone())),
        Contents::Parts { upload, parts } => {
            for part in parts {
                match catalog.part_get(*upload, part, Read::Fresh).await {
                    Ok(Some(found)) => all.push((format!("part {} ", part.number), found.part.chunks)),
                    other => eprintln!("  part {} of {upload}: {other:?}", part.number),
                }
            }
        }
    }
    for (part, chunks) in all {
        for (index, chunk) in chunks.iter().enumerate() {
            eprintln!("  {part}chunk {index}, {} bytes:", chunk.length);
            for offset in &chunk.offsets {
                let owner = meta.shelf_owner(offset.shelf).await;
                let files: Vec<_> = (1..=NODES)
                    .filter_map(|id| {
                        let volume = format!("node{id}/disk1/volumes/{}.vol", offset.volume);
                        Some((id, fs::metadata(dir.join(volume)).ok()?.len()))
                    })
                    .collect();
                eprintln!("    {offset}: the owner is {owner:?}, volumes of that number are {files:?}");
            }
        }
    }
}
