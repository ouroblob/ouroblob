//! What a program does in a cluster that needs a newer one. It needs Docker, for an Oxia
//! server of its own: others that use it would fail.

#![cfg(not(compio_sim))]

use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Error;
use ouroblob_meta::FORMAT;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::address;

#[compio::test]
async fn test_a_program_that_is_too_old_does_not_start() {
    let options = OxiaOptions { namespace: "default".into(), ..OxiaOptions::new(address()) };
    let meta = OxiaMeta::connect_or_create(options.clone()).await.expect("connects");
    assert_eq!(meta.config_get(CLUSTER_FORMAT).await.expect("reads it"), FORMAT);
    meta.config_set(CLUSTER_FORMAT, FORMAT + 1).await.expect("writes it");
    let error = OxiaMeta::connect_or_create(options.clone()).await.expect_err("it is too old");
    assert!(matches!(error, Error::TooOld { found, known: FORMAT } if found == FORMAT + 1), "{error}");
    // Nor in one whose last upgrade isn't finished
    meta.config_set(CLUSTER_FORMAT, 1).await.expect("writes it");
    for may_create in [false, true] {
        let options = options.clone();
        let result = if may_create {
            OxiaMeta::connect_or_create(options).await
        } else {
            OxiaMeta::connect(options).await
        };
        assert!(matches!(result, Err(Error::Skipped { found: 1 })), "{result:?}");
    }
    meta.config_set(CLUSTER_FORMAT, 2).await.expect("writes it");
    OxiaMeta::connect(options).await.expect("connects");
}
