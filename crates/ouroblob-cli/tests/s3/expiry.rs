//! Old objects and uploads are deleted, as the rules of their bucket say.

use std::time::Duration;
use std::time::Instant;

use compio::runtime::Runtime;
use ouroblob_test_s3::Aws;

use crate::aging;
use crate::cluster::Cluster;
use crate::cluster::oxia;
use crate::process::Node;

#[test]
fn test_what_is_old_is_deleted_as_the_rules_say() {
    let Some(cluster) = Cluster::start(3) else { return };
    let aws = Aws::start(&cluster.address);
    aws.run("aws s3 mb s3://old; echo 1 > file");
    let api = |command: &str| aws.run(&format!("aws s3api {command} --bucket old --output text"));
    let missing = aws.run_wrong("aws s3api get-bucket-lifecycle-configuration --bucket old");
    assert!(missing.contains("NoSuchLifecycleConfiguration"), "{missing}");
    aws.run(
        r#"echo '{"Rules": [
                {"ID": "logs", "Status": "Enabled", "Expiration": {"Days": 2},
                 "Filter": {"And": {"Prefix": "logs/", "Tags": [{"Key": "keep", "Value": "no"}]}}},
                {"ID": "uploads", "Status": "Enabled", "Filter": {"Prefix": ""},
                 "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}},
                {"ID": "off", "Status": "Disabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 1}}
            ]}' > rules
           aws s3api put-bucket-lifecycle-configuration --bucket old --lifecycle-configuration file://rules"#,
    );
    let ids = api("get-bucket-lifecycle-configuration --query Rules[].ID");
    assert_eq!(ids.split_whitespace().collect::<Vec<_>>(), ["logs", "uploads", "off"]);
    let wrong = aws.run_wrong(
        "sed s/2/0/ rules > wrong
         aws s3api put-bucket-lifecycle-configuration --bucket old --lifecycle-configuration file://wrong",
    );
    assert!(wrong.contains("InvalidArgument"), "{wrong}");

    // The tags have a word that tells which records to make old
    api("put-object --key logs/old --body file --tagging 'keep=no&age=ancient'");
    api("put-object --key logs/kept --body file --tagging 'keep=yes&age=ancient'");
    api("put-object --key other --body file --tagging 'keep=no&age=ancient'");
    api("put-object --key logs/new --body file --tagging keep=no");
    api("create-multipart-upload --key old --tagging age=ancient");
    api("create-multipart-upload --key new");
    let runtime = Runtime::new().expect("a runtime");
    let changed = runtime
        .block_on(async { aging::make_old(&aging::connect().await, &["object", "upload"], "ancient").await });
    assert_eq!(changed, 4);

    let compactor = Node::start_compactor(&format!("interval = \"1s\"\n{}", oxia()));
    compactor.wait_for("this is the compactor now");
    let keys = |list: &str| {
        let text = api(list);
        text.split_whitespace().map(str::to_owned).collect::<Vec<_>>()
    };
    let end = Instant::now() + Duration::from_secs(60);
    while keys("list-multipart-uploads --query Uploads[].Key") != ["new"]
        || keys("list-objects-v2 --query Contents[].Key") != ["logs/kept", "logs/new", "other"]
    {
        assert!(Instant::now() < end, "the wrong ones are left: {}", api("list-objects-v2"));
        std::thread::sleep(Duration::from_millis(500));
    }
    // It has looked at all of them, and goes on to do so
    compactor.wait_for("deleted old objects and uploads");
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(keys("list-objects-v2 --query Contents[].Key"), ["logs/kept", "logs/new", "other"]);
    assert_eq!(aws.run("aws s3 cp s3://old/logs/kept -"), "1");
    api("delete-bucket-lifecycle");
    aws.run_wrong("aws s3api get-bucket-lifecycle-configuration --bucket old");
}
