//! What `ouroblob finish-upgrade` does while compactors work and wait.

use compio::runtime::Runtime;
use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::natural_address;
use oxia::OxiaClient;

use crate::process::Node;
use crate::process::program;

#[test]
fn test_no_old_compactor_can_work_once_the_upgrade_is_finished() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let (path, address) = (temp.path().join("any.toml"), natural_address());
    let config = format!("oxia = {{ address = \"{address}\", namespace = \"default\" }}\n");
    std::fs::write(&path, &config).expect("writes it");
    let finish = || {
        let output = program().arg("finish-upgrade").arg(&path).output().expect("runs");
        let told = String::from_utf8([output.stdout, output.stderr].concat()).expect("text");
        assert!(output.status.success(), "{told}");
        told
    };
    let runtime = Runtime::new().expect("a runtime");
    let connect = async || {
        let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(address) };
        OxiaMeta::connect_or_create(options).await.expect("connects")
    };
    let meta = runtime.block_on(connect());
    runtime.block_on(meta.config_set(CLUSTER_FORMAT, 2)).expect("works");
    let compactor = Node::start_compactor(&config);
    compactor.wait_for("this is the compactor now");

    // It waits until the one that works has given up the old claim
    let told = finish();
    assert!(told.contains("format 3 now"), "{told}");
    let old = runtime.block_on(OxiaClient::connect(address)).expect("connects");
    let claim = async || {
        let put = old.put("compactor:online", "").ephemeral().expected_record_not_exists();
        put.await.is_ok()
    };
    assert!(!runtime.block_on(claim()), "one of 0.2.0 doesn't get it");
    drop(compactor);
    assert!(!runtime.block_on(claim()), "nor after the last one has ended");

    // As if it had died before it was done: once more does the rest
    runtime.block_on(old.delete("compactor:online").into_future()).expect("it is there");
    let told = finish();
    assert!(told.contains("nothing to do"), "{told}");
    assert!(!runtime.block_on(claim()));
}
