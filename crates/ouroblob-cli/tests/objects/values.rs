use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use futures_util::TryStreamExt;
use ouroblob::Error;
use ouroblob::Event;
use ouroblob::Ouroblob;
use ouroblob_catalog::ValueRecord;
use ouroblob_meta::Error as MetaError;
use ouroblob_meta::KeyPut;
use ouroblob_meta::Keys;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::two_users_addresses;
use ouroblob_test_oxia::users_address;

use crate::cluster::Cluster;
use crate::stored::CHUNK;
use crate::stored::data;

/// The server takes requests a moment after it was started.
async fn connect(namespace: &str) -> Ouroblob {
    let started = Instant::now();
    loop {
        let builder = Ouroblob::builder().cluster("default").namespace(namespace).identity("a test");
        match builder.connect(users_address()).await {
            Ok(ouroblob) => return ouroblob,
            Err(error) => assert!(started.elapsed() < Duration::from_secs(60), "{error}"),
        }
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[compio::test]
async fn test_values_with_a_real_oxia() {
    // Until the server has the namespace. A client alone begins no cluster in it
    let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(users_address()) };
    let started = Instant::now();
    while let Err(error) = OxiaMeta::connect(options.clone()).await
        && !matches!(error, MetaError::NoCluster { .. })
    {
        assert!(started.elapsed() < Duration::from_secs(60), "{error}");
        compio::time::sleep(Duration::from_millis(200)).await;
    }
    let none = Ouroblob::builder().cluster("default").namespace("users").connect(users_address()).await;
    assert!(matches!(none, Err(Error::Invalid(_))), "there is no cluster yet: {none:?}");
    let Some(cluster) = Cluster::start_with(3, false, users_address().to_owned()).await else { return };
    let own = Ouroblob::builder().cluster("default").connect(cluster.oxia()).await;
    assert!(matches!(own, Err(Error::Invalid(_))), "it has the state of the cluster: {own:?}");

    let (ouroblob, other) = (connect("users").await, connect("users").await);
    let mut events = ouroblob.watch("a/").prefix().with_current().await.expect("Oxia works");
    assert_eq!(events.next().await, Some(Event::Current));
    for size in [0, 1, 4096, CHUNK + 1, 17 * CHUNK] {
        let put = ouroblob.put("a/value", data(size)).attribute("size", size.to_string());
        let version = put.index("size", size.to_string()).await.expect("stores it").version;
        let event = events.next().await.expect("the client is open");
        assert_eq!(event, Event::Put { key: "a/value".to_owned(), version, size: size as u64 });
        let get = other.get(size.to_string()).by_index("size").await.expect("Oxia works");
        let found = get.expect("it is there");
        assert_eq!(found.record.attributes["size"], size.to_string());
        let bytes = found.value.bytes_up_to(size as u64).await.expect("reads it");
        assert!(bytes == data(size), "{size}");
    }
    let last = other.head("a/value").fresh().await.expect("Oxia works").expect("it is there").version;
    other.update("a/value").attribute("more", "1").if_version(last.id).await.expect("it is there");
    let old = other.put("a/value", "x").if_version(last.id).await;
    assert!(matches!(old, Err(Error::Conflict { .. })), "{old:?}");
    assert!(matches!(events.next().await, Some(Event::Put { version, .. }) if version.id != last.id));
    other.delete("a/value").await.expect("it is there");
    assert_eq!(events.next().await, Some(Event::Delete { key: "a/value".to_owned() }));

    // With numbers, and those that go away
    for name in ["one", "two"] {
        ouroblob.put("log", name).sequence("logs", [1]).await.expect("stores it");
    }
    let last = ouroblob.get("log-~").before().partition("logs").await.expect("Oxia works");
    assert_eq!(last.expect("it is there").value.bytes().await.expect("reads it"), "two");
    let journal = ouroblob.journal("days");
    let first = journal.append("monday").await.expect("stores it");
    journal.append("tuesday").await.expect("stores it");
    let entries: Vec<_> = journal.read(first).try_collect().await.expect("reads it");
    let days: Vec<_> = entries.iter().map(|entry| &entry.value[..]).collect();
    assert_eq!(days, [&b"monday"[..], b"tuesday"]);

    ouroblob.put("short", "").ephemeral().await.expect("stores it");
    let short = other.head("short").await.expect("Oxia works").expect("it is there");
    assert_eq!(short.version.identity.as_deref(), Some("a test"));
    ouroblob.close().await.expect("closes it");
    assert_eq!(other.head("short").fresh().await.expect("Oxia works"), None);
}

#[compio::test]
async fn test_the_clients_of_a_builder_never_take_one_cluster_for_another() {
    let builder = Ouroblob::builder().cluster("default").namespace("users");
    let mut clients = Vec::new();
    for address in two_users_addresses() {
        let options =
            |namespace: &str| OxiaOptions { namespace: namespace.to_owned(), ..OxiaOptions::new(address) };
        let started = Instant::now();
        while let Err(error) = OxiaMeta::connect_or_create(options("default")).await {
            assert!(started.elapsed() < Duration::from_secs(60), "{error}");
            compio::time::sleep(Duration::from_millis(200)).await;
        }
        // Only the record, as there are no nodes
        let attributes = [("address".to_owned(), address.to_owned())].into();
        let value = ValueRecord { attributes, ..ValueRecord::default() }.encode(&[]).into();
        let keys = OxiaKeys::connect(options("users"), None).await.expect("connects");
        keys.put(KeyPut { key: "same".to_owned(), value, ..KeyPut::default() }).await.expect("Oxia works");
        clients.push((address, builder.clone().connect(address).await.expect("connects")));
    }
    for (address, client) in [&clients[..], &clients[..]].concat() {
        let found = client.head("same").await.expect("Oxia works").expect("it is there");
        assert_eq!(found.attributes["address"], address);
    }
}
