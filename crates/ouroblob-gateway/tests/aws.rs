//! The gateway with a store in memory, as the AWS command line sees it.

use std::num::NonZeroUsize;

use ouroblob_gateway::AccessKey;
use ouroblob_gateway::MemoryStore;
use ouroblob_gateway::Server;
use ouroblob_gateway::ServerOptions;
use ouroblob_test_s3::ACCESS_KEY;
use ouroblob_test_s3::Aws;
use ouroblob_test_s3::SECRET_KEY;

/// Runs a scenario on a server of its own.
async fn run(scenario: fn(&Aws)) {
    let store = MemoryStore::new();
    let key = AccessKey { access_key: ACCESS_KEY.into(), secret_key: SECRET_KEY.into() };
    let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), vec![key]);
    options.threads = NonZeroUsize::new(2);
    let server = Server::start(options, async move || Ok(store.clone())).await.expect("starts");
    scenario(&Aws::start(&server.address().to_string()));
    server.stop().await;
}

#[compio::test]
async fn test_files() {
    run(ouroblob_test_s3::files).await;
}

#[compio::test]
async fn test_requests() {
    run(ouroblob_test_s3::requests).await;
}

#[compio::test]
async fn test_presigned_urls() {
    run(ouroblob_test_s3::presigned_urls).await;
}

#[compio::test]
async fn test_checksums() {
    run(ouroblob_test_s3::checksums).await;
}

#[compio::test]
async fn test_uploads() {
    run(ouroblob_test_s3::uploads).await;
}

#[compio::test]
#[ignore = "it takes long"]
async fn test_many_files() {
    run(ouroblob_test_s3::many_files).await;
}
