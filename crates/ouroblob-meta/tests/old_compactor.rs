//! What a compactor of 0.2.0 finds that has waited since before the upgrade was finished. It needs
//! Docker, for an Oxia server of its own.

#![cfg(not(compio_sim))]

use ouroblob_meta::CLUSTER_FORMAT;
use ouroblob_meta::Claim;
use ouroblob_meta::Error;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_test_oxia::address;
use oxia::OxiaClient;
use oxia::OxiaError;

/// Claims it as 0.2.0 does. Returns whether that is the compactor now.
async fn old_claim(client: &OxiaClient) -> bool {
    match client.get("compactor:online").await {
        Ok(_) => return false,
        Err(error) => assert!(matches!(error, OxiaError::KeyNotFound), "{error}"),
    }
    client.put("compactor:online", vec![8, 2]).ephemeral().expected_record_not_exists().await.is_ok()
}

#[compio::test]
async fn test_no_old_compactor_works_once_the_upgrade_is_finished() {
    let options = OxiaOptions { namespace: "default".into(), ..OxiaOptions::new(address()) };
    let connect = async || OxiaMeta::connect_or_create(options.clone()).await.expect("connects");
    let (first, second, person) = (connect().await, connect().await, connect().await);
    let old = OxiaClient::connect(address()).await.expect("connects");
    let is_taken = |claim| matches!(claim, Err(Error::CompactorClaimed));

    // Before that, all take turns
    person.config_set(CLUSTER_FORMAT, 2).await.expect("works");
    assert_eq!(second.config_get(CLUSTER_FORMAT).await.expect("works"), 2);
    assert!(old_claim(&old).await);
    while first.config_get(CLUSTER_FORMAT).await.expect("works") != 2 {}
    assert!(is_taken(first.compactor_claim().await));
    assert_eq!(person.compactor_format().await.expect("works"), Some(2));
    old.delete("compactor:online").await.expect("it ends");
    assert_eq!(first.compactor_claim().await.expect("is free"), Claim::New);
    assert!(!old_claim(&old).await);

    // The one that works goes on. Nobody else gets in between
    person.config_set(CLUSTER_FORMAT, 3).await.expect("works");
    assert!(!person.old_compactors_stop().await.expect("works"), "it still has the old claim");
    while second.config_get(CLUSTER_FORMAT).await.expect("works") != 3
        || first.config_get(CLUSTER_FORMAT).await.expect("works") != 3
    {}
    assert!(is_taken(second.compactor_claim().await));
    let others = async {
        for _ in 0..50 {
            assert!(is_taken(second.compactor_claim().await), "not even for a moment");
        }
    };
    let (claim, ()) = futures_util::future::join(first.compactor_claim(), others).await;
    assert_eq!(claim.expect("it has it"), Claim::New);
    assert_eq!(first.compactor_claim().await.expect("it has it"), Claim::Kept);
    assert!(is_taken(second.compactor_claim().await));
    assert_eq!(person.compactor_format().await.expect("works"), Some(3));

    // Whoever ends after that leaves it to those of this version
    first.close().await.expect("closes it");
    assert!(!old_claim(&old).await);
    assert_eq!(person.compactor_format().await.expect("works"), None);
    assert_eq!(second.compactor_claim().await.expect("is free"), Claim::New);
    second.close().await.expect("closes it");
    assert!(!old_claim(&old).await);

    // Also if none worked when the upgrade was finished
    old.delete("compactor:online").await.expect("as if it had never been there");
    assert!(person.old_compactors_stop().await.expect("works"));
    assert!(!old_claim(&old).await);
}
