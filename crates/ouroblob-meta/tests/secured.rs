//! Oxia with TLS and a login. It needs Docker.

#![cfg(not(compio_sim))]

use std::time::Duration;
use std::time::Instant;

use futures_util::StreamExt;
use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Expected;
use ouroblob_meta::KeyPlace;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::Nearest;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;
use ouroblob_meta::Records;
use ouroblob_meta::marks_renew;
use ouroblob_meta::namespace_adopt;
use ouroblob_meta::namespace_open;
use ouroblob_test_oxia::Secured;
use ouroblob_test_oxia::secured;

fn options() -> OxiaOptions {
    let Secured { ca, certificate, key, .. } = secured();
    OxiaOptions {
        namespace: "default".into(),
        token: Some(OxiaToken::new(Secured::TOKEN)),
        tls: Some(OxiaTls { ca: Some(ca.clone()), identity: Some((certificate.clone(), key.clone())) }),
        ..OxiaOptions::new(secured().address())
    }
}

/// Waits until the server takes requests.
async fn connect() -> OxiaMeta {
    let started = Instant::now();
    loop {
        match OxiaMeta::connect_or_create(options()).await {
            Ok(meta) => return meta,
            Err(error) => assert!(started.elapsed() < Duration::from_secs(60), "{error}"),
        }
        compio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[compio::test]
async fn test_only_who_has_a_certificate_and_a_token_gets_in() {
    let meta = connect().await;
    meta.config_get(BUCKET_REPLICAS).await.expect("it works");
    let tls = |change: fn(&mut OxiaTls)| {
        let mut tls = options().tls.expect("it has it");
        change(&mut tls);
        Some(tls)
    };
    for (what, wrong) in [
        ("no token", OxiaOptions { token: None, ..options() }),
        ("a token of another service", {
            OxiaOptions { token: Some(OxiaToken::new(Secured::WRONG_TOKEN)), ..options() }
        }),
        ("no TLS", OxiaOptions { tls: None, ..options() }),
        ("no certificate", OxiaOptions { tls: tls(|tls| tls.identity = None), ..options() }),
        ("another CA", OxiaOptions { tls: tls(|tls| tls.ca = None), ..options() }),
    ] {
        // The client says nothing about TLS that fails, but tries again
        let connected = compio::time::timeout(Duration::from_secs(5), OxiaMeta::connect(wrong)).await;
        eprintln!("{what}: {:?}", connected.as_ref().map(|result| result.as_ref().err()));
        assert!(!matches!(connected, Ok(Ok(_))), "{what}");
    }
    meta.close().await.expect("closes it");
}

#[compio::test]
async fn test_a_namespace_of_users_is_whole_until_it_loses_a_mark() {
    let meta = connect().await;
    // Whoever only uses a cluster writes nothing, also with a wrong name
    let wrong = OxiaOptions { namespace: "users".to_owned(), ..options() };
    let result = OxiaMeta::connect(wrong.clone()).await.map(drop);
    assert!(matches!(result, Err(Error::NoCluster { .. })), "{result:?}");
    OxiaMeta::connect(options()).await.expect("there is a cluster").close().await.expect("closes it");

    let own = OxiaKeys::connect(options(), None).await.expect("connects");
    let result = namespace_open(&meta, &own, "default").await;
    assert!(matches!(result, Err(Error::NamespaceTaken { .. })), "{result:?}");
    assert!(meta.namespace_list().await.expect("works").is_empty());

    let users = OxiaOptions { namespace: "users".to_owned(), ..options() };
    let users = OxiaKeys::connect(users, None).await.expect("connects");
    let id = namespace_open(&meta, &users, "users").await.expect("opens it");
    assert_eq!(namespace_open(&meta, &users, "users").await.expect("opens it"), id);
    assert_eq!(meta.namespace_list().await.expect("works"), [id]);
    // Nor does anybody make a cluster of it now that it has keys of users
    for may_create in [false, true] {
        let wrong = wrong.clone();
        let result = if may_create {
            OxiaMeta::connect_or_create(wrong).await
        } else {
            OxiaMeta::connect(wrong).await
        };
        match result.map(drop) {
            Err(Error::NoCluster { .. }) if !may_create => {}
            Err(Error::NamespaceTaken { .. }) if may_create => {}
            result => panic!("{result:?}"),
        }
    }
    let all = users.list("", "", &KeyPlace::default()).await.expect("works").collect::<Vec<_>>().await;
    assert!(all.is_empty(), "{all:?}");
    let is_whole = async || meta.namespaces_are_whole(&[id].into()).await.expect("works");
    assert!(is_whole().await);

    // Found by its place among all, as its partition isn't known here
    let keys = meta.namespace_keys(id).await.expect("works").expect("it is known");
    let mark = "__ouroblob/mark-0007";
    let mut left = 0;
    while keys.delete(mark, Expected::Any, Some(&format!("mark-{left}"))).await.expect("works")
        != ouroblob_meta::Deleted::Done
    {
        left += 1;
    }
    assert!(!is_whole().await);
    assert!(matches!(
        namespace_open(&meta, &users, "users").await,
        Err(Error::NamespaceLost { lost: 1, .. })
    ));
    marks_renew(&users, id).await.expect("works");
    assert!(is_whole().await);
    // Our own record of it is lost
    let stored = meta.record_get("namespace:users").await.expect("works").expect("it is there");
    assert!(meta.record_delete("namespace:users", stored.version).await.expect("works"));
    assert!(matches!(namespace_open(&meta, &users, "users").await, Err(Error::NamespaceTaken { .. })));
    assert_eq!(namespace_adopt(&meta, &users, "users").await.expect("adopts it"), id);
    assert_eq!(namespace_open(&meta, &users, "users").await.expect("opens it"), id);
    let nope = OxiaOptions { namespace: "nope".to_owned(), ..options() };
    let result = OxiaKeys::connect(nope.clone(), None).await.map(drop);
    assert!(matches!(result, Err(Error::NoNamespace { .. })), "{result:?}");
    // Only after it was told so for a while
    let (started, time) = (Instant::now(), Duration::from_secs(6));
    assert!(OxiaKeys::connect_or_gone(&meta, nope, time).await.expect("Oxia answers").is_none());
    assert!(started.elapsed() >= time);
    let there = OxiaOptions { namespace: "users".to_owned(), ..options() };
    assert!(OxiaKeys::connect_or_gone(&meta, there, time).await.expect("Oxia answers").is_some());
    let found = keys.get("a", Nearest::Equal, &KeyPlace::default()).await.expect("works");
    assert_eq!(found, None);
    assert!(meta.namespace_keys(ouroblob_types::Uuid::from_u128(1)).await.expect("works").is_none());
    meta.close().await.expect("closes it");
}

#[compio::test]
async fn test_another_token_counts_without_a_new_connection() {
    drop(connect().await);
    let options = options();
    let token = options.token.clone().expect("it has one");
    let meta = OxiaMeta::connect_or_create(options).await.expect("connects");
    // It writes in a stream that Oxia has let in already, but asks anew each time
    let ask = async || meta.node_list().await;
    ask().await.expect("it works");
    token.set(&OxiaToken::new(Secured::WRONG_TOKEN));
    let error = ask().await.expect_err("it is for another service");
    assert!(matches!(error, Error::Store(_)), "{error}");
    assert!(!format!("{error:?} {token:?}").contains(Secured::WRONG_TOKEN), "{error:?}");
    token.set(&OxiaToken::new(Secured::TOKEN));
    ask().await.expect("it works again");
}
