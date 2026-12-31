//! What `ouroblob accept-loss` does after Oxia has lost some records.

use std::path::Path;

use ouroblob_catalog::Guards;
use ouroblob_catalog::OxiaCatalog;
use ouroblob_meta::Error;
use ouroblob_meta::KeyOrder;
use ouroblob_meta::Keys;
use ouroblob_meta::MemoryNamespace;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::Records;
use ouroblob_meta::guard_keys;
use ouroblob_meta::namespace_open;
use ouroblob_test_oxia::users_address;
use oxia::OxiaClient;

use crate::process::program;

fn options(namespace: &str) -> OxiaOptions {
    OxiaOptions { namespace: namespace.to_owned(), ..OxiaOptions::new(users_address()) }
}

/// Runs a command with this config. Returns whether it works, and all that it says.
fn run(command: &str, config: &Path, more: &[&str]) -> (bool, String) {
    let output = program().arg(command).arg(config).args(more).output().expect("runs");
    let told = String::from_utf8_lossy(&output.stdout) + String::from_utf8_lossy(&output.stderr);
    eprintln!("{command} {more:?}: {told}");
    (output.status.success(), told.into_owned())
}

async fn record_lose(meta: &OxiaMeta, key: &str) {
    let stored = meta.record_get(key).await.expect("works").expect("it is there");
    assert!(meta.record_delete(key, stored.version).await.expect("works"));
}

#[compio::test]
async fn test_after_a_loss_it_is_as_before_once_that_is_accepted() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let config = temp.path().join("any.toml");
    let text = format!("oxia = {{ address = \"{}\", namespace = \"default\" }}\n", users_address());
    std::fs::write(&config, text).expect("writes it");
    let meta = OxiaMeta::connect_or_create(options("default")).await.expect("connects");
    let catalog = OxiaCatalog::new(meta.clone());
    catalog.guards_check().await.expect("makes them");
    let users = OxiaKeys::connect(options("users"), None).await.expect("connects");
    let id = namespace_open(&meta, &users, "users").await.expect("opens it");
    let accept = |more: &[&str]| run("accept-loss", &config, more);
    let has_told = |text: &str| run("status", &config, &[]).1.contains(text);

    let (is_done, told) = accept(&[]);
    assert!(is_done && told.contains("nothing to do"), "{told}");
    assert!(!has_told("lost records") && !has_told("may have lost keys"));

    // In both namespaces
    let raw = OxiaClient::builder().service_address(users_address()).namespace("users");
    let raw = raw.build().await.expect("connects");
    let lose_marks = async || {
        raw.delete_range("__ouroblob/mark-0007", "__ouroblob/mark-0009").await.expect("works");
        let opened = namespace_open(&meta, &users, "users").await;
        assert!(matches!(opened, Err(Error::NamespaceLost { lost: 2, .. })), "{opened:?}");
    };
    record_lose(&meta, &guard_keys()[5]).await;
    lose_marks().await;
    assert!(catalog.guards_check().await.is_err());
    assert!(has_told("lost records") && has_told("may have lost keys"));
    let (is_done, told) = accept(&[]);
    assert!(is_done && told.contains("deletes again"), "{told}");
    catalog.guards_check().await.expect("all are there");
    assert_eq!(namespace_open(&meta, &users, "users").await.expect("opens it"), id);

    // The cluster has forgotten the namespace
    record_lose(&meta, "namespace:users").await;
    let opened = namespace_open(&meta, &users, "users").await;
    assert!(matches!(opened, Err(Error::NamespaceTaken { .. })), "{opened:?}");
    let (is_done, told) = accept(&["users"]);
    assert!(is_done && told.contains(&format!("old id {id}")), "{told}");
    assert_eq!(namespace_open(&meta, &users, "users").await.expect("opens it"), id);
    let (is_done, told) = accept(&["users"]);
    assert!(!is_done && told.contains("knows it already"), "{told}");
    let (is_done, told) = accept(&["nope"]);
    assert!(!is_done && told.contains("no namespace nope"), "{told}");

    // One that is gone doesn't keep the others
    let gone = MemoryNamespace::new(KeyOrder::Natural).connect("a");
    let gone = namespace_open(&meta, &gone, "gone").await.expect("opens it");
    lose_marks().await;
    assert!(
        has_told("may have lost keys")
            && has_told(&format!(
                "nobody can tell whether keys of users are lost, so no data of values is deleted: {gone}"
            ))
    );
    let (is_done, told) = accept(&[]);
    assert!(!is_done && told.contains(&gone.to_string()) && !told.contains(&id.to_string()), "{told}");
    assert_eq!(namespace_open(&meta, &users, "users").await.expect("opens it"), id);
    users.close().await.expect("closes it");
    meta.close().await.expect("closes it");
}
