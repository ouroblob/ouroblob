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
