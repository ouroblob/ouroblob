use super::*;

fn find<'a>(host: &'a str, path: &'a str) -> Result<Address<'a>, Code> {
    Address::find(host, path, Some("s3.example.com")).map_err(|error| error.code)
}

#[test]
fn test_the_bucket_is_in_the_path() {
    for host in ["localhost:9000", "s3.example.com", "S3.example.com:80", "[::1]:80", "bucket.other.com"] {
        assert_eq!(find(host, "/"), Ok(Address::Service));
        assert_eq!(find(host, "/bucket"), Ok(Address::Bucket("bucket")));
        assert_eq!(find(host, "/bucket/"), Ok(Address::Bucket("bucket")));
        assert_eq!(find(host, "/bucket//a/../b/"), Ok(Address::Object("bucket", "/a/../b/")));
    }
}

#[test]
fn test_the_bucket_is_in_the_host() {
    for host in ["my.bucket.s3.example.com", "my.bucket.S3.example.com:9000"] {
        assert_eq!(find(host, "/"), Ok(Address::Bucket("my.bucket")));
        assert_eq!(find(host, "/a/b"), Ok(Address::Object("my.bucket", "a/b")));
    }
    assert_eq!(Address::find("a.b", "/bucket", None), Ok(Address::Bucket("bucket")));
}

#[test]
fn test_names_are_checked() {
    for bucket in
        ["ab", "Bucket", "-bucket", "bucket-", "buc..ket", "buc_ket", "1.2.3.4", "-", &"a".repeat(64)]
    {
        assert_eq!(find("host", &format!("/{bucket}/a")), Err(Code::InvalidBucketName), "{bucket}");
    }
    find("host", &format!("/bucket/{}", "a".repeat(1024))).expect("it is just short enough");
    let long = format!("/bucket/{}", "a".repeat(1025));
    assert_eq!(find("host", &long), Err(Code::KeyTooLongError));
}
