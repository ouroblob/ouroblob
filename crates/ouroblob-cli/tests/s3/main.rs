//! What the AWS command line does with real nodes, a gateway and an Oxia server. The
//! rest of it runs with `just aws-test`.

#![allow(clippy::disallowed_methods, reason = "a test may block its thread")]

#[path = "../program/aging.rs"]
mod aging;
mod archive;
mod cluster;
mod expiry;
#[path = "../program/process.rs"]
#[allow(dead_code, reason = "the tests of the program use the rest")]
mod process;

use ouroblob_test_s3::Aws;

use crate::cluster::Cluster;

/// Runs scenarios on one cluster, after each other.
fn run(nodes: u64, scenarios: &[fn(&Aws)]) {
    let Some(cluster) = Cluster::start(nodes) else { return };
    let aws = Aws::start(&cluster.address);
    for scenario in scenarios {
        scenario(&aws);
    }
}

#[test]
fn test_most_scenarios() {
    run(
        3,
        &[
            ouroblob_test_s3::files,
            ouroblob_test_s3::requests,
            ouroblob_test_s3::presigned_urls,
            ouroblob_test_s3::checksums,
            ouroblob_test_s3::uploads,
            ouroblob_test_s3::tags_and_cors,
        ],
    );
}

#[test]
#[ignore = "it takes long: `just aws-test`"]
fn test_all_scenarios() {
    run(
        4,
        &[
            ouroblob_test_s3::files,
            ouroblob_test_s3::requests,
            ouroblob_test_s3::presigned_urls,
            ouroblob_test_s3::checksums,
            ouroblob_test_s3::uploads,
            ouroblob_test_s3::tags_and_cors,
            ouroblob_test_s3::many_files,
        ],
    );
}
