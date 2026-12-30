use crate::aws::Aws;

#[test]
fn test_files_are_copied_and_synced() {
    let aws = Aws::start();
    aws.run(
        "aws s3 mb s3://bucket
         head -c 20000000 /dev/urandom > large
         echo small > 'small é+ &.txt'
         aws s3 cp large s3://bucket/large
         aws s3 cp 'small é+ &.txt' s3://bucket/dir/ --content-type text/x --metadata a=b
         aws s3 cp s3://bucket/large large.back
         same large large.back
         aws s3 cp s3://bucket/large s3://bucket/copy/large
         aws s3 cp s3://bucket/copy/large large.copy
         same large large.copy",
    );
    assert_eq!(aws.run("aws s3 cp 's3://bucket/dir/small é+ &.txt' -"), "small");
    let list = aws.run("aws s3 ls s3://bucket");
    assert!(list.contains("PRE dir/") && list.contains("20000000 large"), "{list}");
    aws.run(
        "mkdir -p tree/sub; for i in $(seq 20); do echo $i > tree/sub/$i; done; echo 0 > tree/0
         aws s3 sync tree s3://bucket/tree
         aws s3 sync s3://bucket/tree back
         for i in 0 $(seq -f sub/%g 20); do same tree/$i back/$i; done",
    );
    assert_eq!(aws.run("aws s3 sync tree s3://bucket/tree"), "", "nothing is left to sync");
    assert_eq!(aws.run("aws s3 ls --recursive s3://bucket/tree/ | wc -l"), "21");
    aws.run_wrong("aws s3 rb s3://bucket");
    aws.run("aws s3 rm --recursive s3://bucket/tree; aws s3 rb --force s3://bucket");
    assert_eq!(aws.run("aws s3 ls"), "");
}

#[test]
fn test_single_requests() {
    let aws = Aws::start();
    let etag = aws.run(
        "aws s3api create-bucket --bucket bucket > /dev/null
         echo 0123456789 > file
         aws s3api put-object --bucket bucket --key a --body file --if-none-match '*' --query ETag",
    );
    let get = "aws s3api get-object --bucket bucket --key a out --query ContentLength";
    assert_eq!(aws.run(&format!("{get} --range bytes=2-4; cat out")), "3\n234");
    assert_eq!(aws.run(&format!("{get} --if-match {etag}")), "11");
    let error = aws.run_wrong(&format!("{get} --if-none-match {etag}"));
    assert!(error.contains("304"), "{error}");
    let put = "aws s3api put-object --bucket bucket --key a --body file --query ETag";
    let error = aws.run_wrong(&format!("{put} --if-none-match '*'"));
    assert!(error.contains("PreconditionFailed"), "{error}");
    aws.run(&format!("{put} --if-match {etag}"));
    for algorithm in ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"] {
        let sum = aws.run(&format!("{put} --checksum-algorithm {algorithm} --query Checksum{algorithm}"));
        assert!(sum.len() > 8, "{algorithm}: {sum}");
    }
    let deleted = aws.run(
        "aws s3api delete-objects --bucket bucket --delete 'Objects=[{Key=a},{Key=b}]' --query 'length(Deleted)'",
    );
    assert_eq!(deleted, "2");
}

#[test]
fn test_a_presigned_url_works_without_keys() {
    let aws = Aws::start();
    aws.run("aws s3 mb s3://bucket; echo data | aws s3 cp - 's3://bucket/a b+é'");
    let presign = "aws s3 presign 's3://bucket/a b+é'";
    assert_eq!(aws.run(&format!("curl -sSf \"$({presign})\"")), "data");
    assert!(aws.run(&format!("curl -sS \"$({presign} | sed s/.$//)\"")).contains("SignatureDoesNotMatch"));
    assert!(
        aws.run(&format!("url=$({presign} --expires-in 1); sleep 2; curl -sS \"$url\"")).contains("expired")
    );
}
