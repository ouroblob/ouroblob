use crate::Aws;

/// Stores checksums with objects and uploads, and gets them back.
///
/// # Panics
///
/// When something isn't as it should be.
pub fn checksums(aws: &Aws) {
    aws.run(
        "aws s3 mb s3://checksums
         head -c 12000000 /dev/urandom > sums
         head -c 5242880 sums > sums.1; tail -c +5242881 sums > sums.2",
    );
    let api = |command: &str| {
        aws.run(&format!("aws s3api {command} --bucket checksums --key a --output text")).replace('\t', " ")
    };
    let whole = api("put-object --body sums --checksum-algorithm CRC32 --query ChecksumCRC32");
    let head = "head-object --checksum-mode ENABLED --query";
    assert_eq!(api(&format!("{head} [ChecksumCRC32,ChecksumType]")), format!("{whole} FULL_OBJECT"));
    // It would tell if the data didn't match
    aws.run("aws s3 cp s3://checksums/a sums.back; same sums sums.back");
    for (algorithm, kind) in [("CRC32", "FULL_OBJECT"), ("SHA256", "COMPOSITE")] {
        let upload =
            api(&format!("create-multipart-upload --checksum-algorithm {algorithm} --query UploadId"));
        for number in [1, 2] {
            api(&format!(
                "upload-part --upload-id {upload} --part-number {number} --body sums.{number} \
                 --checksum-algorithm {algorithm} --query ETag"
            ));
        }
        let parts = api(&format!(
            "list-parts --upload-id {upload} --query \
             'join(`,`, Parts[].join(``, [`{{PartNumber=`, to_string(PartNumber), `,ETag=`, ETag, \
             `,Checksum{algorithm}=`, Checksum{algorithm}, `}}`]))'"
        ));
        let sum = api(&format!(
            "complete-multipart-upload --upload-id {upload} --multipart-upload 'Parts=[{parts}]' \
             --query Checksum{algorithm}"
        ));
        assert_eq!(api(&format!("{head} [Checksum{algorithm},ChecksumType]")), format!("{sum} {kind}"));
        assert_eq!(sum == whole, algorithm == "CRC32", "{sum}");
    }
    aws.run("aws s3 rb --force s3://checksums");
}

/// Uploads in parts that are listed, copied and given up.
///
/// # Panics
///
/// When something isn't as it should be.
pub fn uploads(aws: &Aws) {
    aws.run("aws s3 mb s3://uploads; head -c 6000000 /dev/urandom > part; aws s3 cp part s3://uploads/a");
    let api = |command: &str| aws.run(&format!("aws s3api {command} --bucket uploads --output text"));
    let upload = api("create-multipart-upload --key b --query UploadId");
    assert_eq!(api("list-multipart-uploads --query Uploads[].Key"), "b");
    let copy = format!(
        "upload-part-copy --key b --upload-id {upload} --copy-source uploads/a \
         --query CopyPartResult.ETag --part-number"
    );
    let first = api(&format!("{copy} 1"));
    let last = api(&format!("{copy} 2 --copy-source-range bytes=0-9"));
    let complete = |parts: &str| {
        format!(
            "complete-multipart-upload --key b --upload-id {upload} --multipart-upload 'Parts=[{parts}]' \
             --query Key"
        )
    };
    let part = |number, etag: &str| format!("{{PartNumber={number},ETag={etag}}}");
    let error = aws.run_wrong(&format!(
        "aws s3api {} --bucket uploads",
        complete(&format!("{},{}", part(1, &last), part(2, &first)))
    ));
    assert!(error.contains("InvalidPart"), "{error}");
    assert_eq!(api(&complete(&format!("{},{}", part(1, &first), part(2, &last)))), "b");
    aws.run("aws s3 cp s3://uploads/b part.back; (cat part; head -c 10 part) > part.both; same part.both part.back");
    let upload = api("create-multipart-upload --key c --query UploadId");
    aws.run(&format!("aws s3api abort-multipart-upload --bucket uploads --key c --upload-id {upload}"));
    assert_eq!(api("list-multipart-uploads --query Uploads"), "None");
    aws.run("aws s3 rb --force s3://uploads");
}

/// Copies more files than one page of a list has, and one that is really large.
///
/// # Panics
///
/// When something isn't as it should be.
pub fn many_files(aws: &Aws) {
    aws.run(
        "aws s3 mb s3://many
         mkdir -p many/a many/b; for i in $(seq 1100); do echo $i > many/a/$i; done; echo 0 > many/b/0
         aws s3 sync --only-show-errors many s3://many",
    );
    assert_eq!(aws.run("aws s3 ls --recursive s3://many | wc -l"), "1101");
    assert_eq!(aws.run("aws s3 ls s3://many | wc -l"), "2");
    aws.run("aws s3 sync --only-show-errors s3://many many.back; same many/a/1100 many.back/a/1100");
    aws.run("aws s3 rm --only-show-errors --recursive s3://many/a");
    assert_eq!(aws.run("aws s3 ls --recursive s3://many | wc -l"), "1");
    aws.run(
        "head -c 300000000 /dev/urandom > huge
         aws s3 cp --only-show-errors huge s3://many/huge
         aws s3 cp --only-show-errors s3://many/huge huge.back
         same huge huge.back
         rm huge huge.back
         aws s3 rb --force s3://many",
    );
}

/// Gives objects tags in all ways that there are, and lets pages of another origin use a bucket.
///
/// # Panics
///
/// When something isn't as it should be.
pub fn tags_and_cors(aws: &Aws) {
    aws.run("aws s3 mb s3://tags; echo 1 > file");
    let api = |command: &str| aws.run(&format!("aws s3api {command} --bucket tags --output text"));
    let tags = |key: &str| {
        let list = "get-object-tagging --query 'join(`&`, TagSet[].join(`=`, [Key, Value]))'";
        api(&format!("{list} --key {key}"))
    };
    api("put-object --key a --body file --tagging 'x=1&y=%C3%BC%20%2B'");
    assert_eq!(tags("a"), "x=1&y=ü +");
    assert_eq!(api("get-object --key a out --query TagCount"), "2");
    aws.run("aws s3 cp s3://tags/a s3://tags/b");
    assert_eq!(tags("b"), "x=1&y=ü +", "a copy has the same");
    api("copy-object --key c --copy-source tags/a --tagging-directive REPLACE --tagging z=3");
    assert_eq!(tags("c"), "z=3");
    let upload = api("create-multipart-upload --key d --tagging u=4 --query UploadId");
    let part =
        api(&format!("upload-part --key d --upload-id {upload} --part-number 1 --body file --query ETag"));
    let parts = format!("Parts=[{{PartNumber=1,ETag={part}}}]");
    api(&format!("complete-multipart-upload --key d --upload-id {upload} --multipart-upload '{parts}'"));
    assert_eq!(tags("d"), "u=4");
    let etag = api("head-object --key a --query ETag");
    api("put-object-tagging --key a --tagging 'TagSet=[{Key=n,Value=5}]'");
    assert_eq!((tags("a"), api("head-object --key a --query ETag")), ("n=5".to_owned(), etag));
    api("delete-object-tagging --key a");
    assert_eq!(tags("a"), "");

    let missing = aws.run_wrong("aws s3api get-bucket-cors --bucket tags");
    assert!(missing.contains("NoSuchCORSConfiguration"), "{missing}");
    aws.run(
        r#"echo '{"CORSRules": [{"AllowedOrigins": ["https://*.example"], "AllowedMethods": ["GET", "PUT"],
                "AllowedHeaders": ["x-amz-*"], "ExposeHeaders": ["ETag"], "MaxAgeSeconds": 60}]}' > cors
           aws s3api put-bucket-cors --bucket tags --cors-configuration file://cors"#,
    );
    assert_eq!(api("get-bucket-cors --query CORSRules[].AllowedOrigins[]"), "https://*.example");
    // What a browser asks before it lets a page write, without a key
    let ask = |origin: &str| {
        aws.run(&format!(
            "curl -sSi -X OPTIONS -H 'Origin: {origin}' -H 'Access-Control-Request-Method: PUT' \
             -H 'Access-Control-Request-Headers: x-amz-date' \"$AWS_ENDPOINT_URL/tags/a\""
        ))
        .to_ascii_lowercase()
    };
    let (allowed, refused) = (ask("https://a.example"), ask("https://a.other"));
    assert!(
        allowed.starts_with("http/1.1 200") && allowed.contains("access-control-max-age: 60"),
        "{allowed}"
    );
    assert!(allowed.contains("access-control-allow-origin: https://a.example"), "{allowed}");
    assert!(refused.starts_with("http/1.1 403") && !refused.contains("allow-origin"), "{refused}");
    let page = aws.run("curl -sSi -H 'Origin: https://a.example' \"$(aws s3 presign s3://tags/a)\"");
    let page = page.to_ascii_lowercase();
    assert!(page.contains("access-control-expose-headers: etag") && page.ends_with("\n1"), "{page}");
    api("delete-bucket-cors");
    aws.run_wrong("aws s3api get-bucket-cors --bucket tags");
    aws.run("aws s3 rb --force s3://tags");
}
