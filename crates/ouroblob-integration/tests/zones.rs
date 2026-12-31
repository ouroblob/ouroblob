//! Objects on nodes in several zones, of which one is lost.
#![cfg(compio_sim)]

use std::time::Duration;

use compio::time::sleep;
use compio_sim::net;
use compio_sim::net::Group;
use compio_sim::rand::below;
use futures_util::future::join;
use ouroblob::objects::Client;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;

/// The gateway is in the same zone as the nodes with an odd number, and is lost with them
/// right after it has confirmed an object.
#[compio_sim::test]
async fn test_an_object_that_was_just_confirmed_outlives_the_zone_of_its_gateway() {
    let scene = ObjectScene::start(6, 3).await;
    let far = || scene.nodes.iter().filter(|node| node.id().get() % 2 == 0);
    for node in far() {
        net::add_latency(Group::outside(), node.machine(), Duration::from_millis(10));
    }
    for number in 0..10 {
        let (name, size) = (format!("a{number}"), 1 + below(100_000));
        let content = Content { seed: number, size };
        let writer = scene.client.object_writer(BUCKET, &name, WriterOptions::default()).await;
        let mut writer = writer.expect("the store works");
        for piece in content.pieces(0..size) {
            writer.write(piece).await.expect("the nodes work");
        }
        writer.close("etag", None).await.expect("the nodes work");
        for node in &scene.nodes {
            net::partition(Group::outside(), node.machine());
        }
        // Until the gateway has given up all that it had begun
        sleep(Duration::from_secs(30)).await;

        for node in far() {
            net::heal(Group::outside(), node.machine());
        }
        let meta = scene.store.connect();
        let other = Client::new(MemoryCatalog::new(meta.clone()), meta, "a");
        let reader = other.object_reader(BUCKET, &name, ReaderOptions::default()).await;
        let read = content.check(reader.expect("it is there"), 0..size).await;
        read.unwrap_or_else(|error| panic!("{name} was only in the zone that is lost: {error}"));
        net::heal_all();
        sleep(Duration::from_secs(11)).await;
    }
}

/// Either zone is lost for good, also the one of the client, which goes on.
#[compio_sim::test]
async fn test_nothing_is_lost_with_a_zone_while_a_client_writes() {
    let scene = ObjectScene::start(6, 3).await;
    let work = async {
        for _ in 0..200 {
            // It may fail, but then the object isn't there
            _ = scene.write(Content::small()).await;
            sleep(Duration::from_millis(below(200))).await;
        }
    };
    let lose = async {
        sleep(Duration::from_millis(below(20_000))).await;
        let zone = below(2);
        for node in scene.nodes.iter().filter(|node| node.id().get() % 2 == zone) {
            node.cut_power();
            net::partition(Group::outside(), node.machine());
        }
    };
    join(work, lose).await;
    assert!(scene.written.borrow().len() > 100, "the other zone is enough");
    scene.check().await;
}
