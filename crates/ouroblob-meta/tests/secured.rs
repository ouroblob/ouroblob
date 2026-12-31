//! Oxia with TLS and a login. It needs Docker.

#![cfg(not(compio_sim))]

use std::time::Duration;
use std::time::Instant;

use ouroblob_meta::BUCKET_REPLICAS;
use ouroblob_meta::Cluster;
use ouroblob_meta::Error;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;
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
        match OxiaMeta::connect(options()).await {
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
async fn test_another_token_counts_without_a_new_connection() {
    drop(connect().await);
    let options = options();
    let token = options.token.clone().expect("it has one");
    let meta = OxiaMeta::connect(options).await.expect("connects");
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
