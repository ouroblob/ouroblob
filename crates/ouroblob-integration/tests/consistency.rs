//! Clients of several gateways that write, read, list and delete the same objects while
//! nodes, gateways, the network and the store of the cluster state fail. All that they
//! were told must be true.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::num::NonZeroU32;
use std::time::Duration;

use compio::time::sleep;
use compio_sim::fs::Disk;
use compio_sim::fs::OpFilter;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_util::future::join;
use futures_util::future::join3;
use ouroblob::objects::CatalogError;
use ouroblob::objects::Error;
use ouroblob_integration::BUCKET;
use ouroblob_integration::GatewayClients;
use ouroblob_integration::GatewayProcess;
use ouroblob_integration::StorageNode;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::MemoryStore;
use ouroblob_meta::Meta;
use ouroblob_test_history::Round;
use ouroblob_test_history::Workload;
use ouroblob_test_history::check;

const EIO: i32 = 5;
/// How long a gateway may still find what was replaced through another one.
const STALENESS: Duration = Duration::ZERO;
const NODES: u64 = 3;
const GATEWAYS: usize = 3;

async fn sleep_up_to(ms: u64) {
    sleep(Duration::from_millis(below(ms))).await;
}

/// Lets things happen to one node after another.
async fn disturb_nodes(nodes: &[StorageNode], is_over: &Cell<bool>) {
    while !is_over.get() {
        sleep_up_to(3000).await;
        let node = &nodes[below(NODES) as usize];
        let machine = node.machine();
        match below(5) {
            0 => node.kill(),
            1 => node.cut_power(),
            2 => net::partition(Group::outside(), machine),
            3 => net::add_latency(Group::outside(), machine, Duration::from_millis(below(3000))),
            _ => Disk::from_machine(machine).fail_at(1 + below(20), EIO, OpFilter::any()),
        }
        sleep_up_to(5000).await;
        if chance(0.5) {
            node.end_session();
        }
        sleep_up_to(5000).await;
        net::heal(Group::outside(), machine);
        Disk::from_machine(machine).stop_failing();
        node.kill();
        node.restart();
        while !node.is_ready() {
            sleep(Duration::from_millis(100)).await;
        }
    }
}

/// Lets things happen to one gateway after another.
async fn disturb_gateways(gateways: &[GatewayProcess], nodes: &[StorageNode], is_over: &Cell<bool>) {
    while !is_over.get() {
        sleep_up_to(2000).await;
        let gateway = &gateways[below(GATEWAYS as u64) as usize];
        let node = nodes[below(NODES) as usize].machine();
        match below(5) {
            0 => gateway.kill(),
            1 => gateway.set_store_away(true),
            2 => net::partition(gateway.machine(), node),
            3 => net::reset(gateway.machine(), node),
            _ => gateway.faults.loss.set(0.3),
        }
        // Longer than a gateway tries to reach the store
        sleep_up_to(if chance(0.2) { 15_000 } else { 2000 }).await;
        net::heal(gateway.machine(), node);
        gateway.faults.loss.set(0.02);
        gateway.set_store_away(false);
        gateway.kill();
        gateway.restart();
    }
}

#[compio_sim::test]
async fn test_all_answers_can_be_true() {
    run(false, false).await;
}

#[compio_sim::test]
async fn test_all_answers_can_be_true_if_some_have_conditions() {
    run(true, false).await;
}

#[compio_sim::test]
#[ignore = "a new object may come back after it was deleted when the store repeats its write"]
async fn test_all_answers_can_be_true_if_the_store_repeats_writes() {
    run(false, true).await;
}

async fn run(is_mixed: bool, repeats_new: bool) {
    let store = MemoryStore::new();
    let nodes: Vec<_> = (1..=NODES).map(|id| StorageNode::start(&store, id, "a", true)).collect();
    let meta = store.connect();
    let replicas = NonZeroU32::new(3).expect("not zero");
    meta.config_set(BUCKET_REPLICAS, replicas).await.expect("the store works");
    while !nodes.iter().all(StorageNode::is_ready) {
        sleep(Duration::from_millis(100)).await;
    }
    let gateways: Vec<_> = (1..=GATEWAYS).map(|id| GatewayProcess::start(&store, id)).collect();
    // A try without an answer may have made it
    while !matches!(
        gateways[0].ask(async |gateway| gateway.bucket_create(BUCKET).await).await,
        Some(Ok(_) | Err(Error::Catalog(CatalogError::BucketExists { .. })))
    ) {
        sleep(Duration::from_millis(100)).await;
    }

    gateways.iter().for_each(|gateway| gateway.faults.repeats_new.set(repeats_new));
    let workload = Workload::new(GatewayClients(gateways.clone()), "");
    let round = Round {
        gateways: GATEWAYS,
        clients: 8,
        requests: 25,
        objects: 3,
        is_mixed,
        pause: Duration::from_millis(500),
        patience: Duration::from_secs(120),
    };
    for _ in 0..2 {
        let is_over = Cell::new(false);
        let disturb_store = async {
            while !is_over.get() {
                sleep_up_to(20_000).await;
                store.set_away(true);
                sleep_up_to(3000).await;
                store.set_away(false);
            }
        };
        let (_, events) = join(
            join3(
                disturb_nodes(&nodes, &is_over),
                disturb_gateways(&gateways, &nodes, &is_over),
                disturb_store,
            ),
            workload.round(round, async {
                is_over.set(true);
                sleep(Duration::from_secs(60)).await;
            }),
        )
        .await;
        check(&events, STALENESS).unwrap_or_else(|wrong| panic!("{wrong}"));
    }
}
