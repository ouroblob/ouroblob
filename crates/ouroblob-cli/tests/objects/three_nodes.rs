use crate::cluster::Cluster;

#[compio::test]
async fn test_a_client_finds_the_cluster() {
    let Some(cluster) = Cluster::start().await else { return };
    let client = cluster.client().await;
    assert_eq!(client.bucket_create("bucket").await.expect("creates it").replicas, 3);
    assert_eq!(client.bucket_get("bucket").await.expect("finds it").name, "bucket");
}
