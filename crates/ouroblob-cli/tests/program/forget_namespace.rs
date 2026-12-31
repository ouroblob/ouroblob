//! What `ouroblob forget-namespace` does.

use ouroblob::Ouroblob;
use ouroblob_meta::Keys;
use ouroblob_meta::Meta;
use ouroblob_meta::Namespaces;
use ouroblob_meta::OxiaKeys;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::namespace_given_up;
use ouroblob_meta::namespace_open;
use ouroblob_test_oxia::two_users_addresses;

use crate::process::program;

#[compio::test]
async fn test_a_namespace_is_forgotten_once_nobody_uses_it() {
    let (temp, address) = (tempfile::tempdir().expect("a temporary directory"), two_users_addresses()[0]);
    let config = temp.path().join("any.toml");
    let text = format!("oxia = {{ address = \"{address}\", namespace = \"default\" }}\n");
    std::fs::write(&config, text).expect("writes it");
    let forget = |more: &[&str]| {
        let output = program().arg("forget-namespace").arg(&config).args(more).output().expect("runs");
        let told = String::from_utf8([output.stdout, output.stderr].concat()).expect("text");
        eprintln!("{more:?}: {told}");
        (output.status.success(), told)
    };
    let options =
        |namespace: &str| OxiaOptions { namespace: namespace.to_owned(), ..OxiaOptions::new(address) };
    let meta = OxiaMeta::connect_or_create(options("default")).await.expect("connects");
    let (is_done, told) = forget(&["users", "--delete-data"]);
    assert!(!is_done && told.contains("doesn't know it"), "{told}");

    let builder = Ouroblob::builder().cluster("default").namespace("users");
    let user = builder.connect(address).await.expect("connects");
    let id = meta.namespace_list().await.expect("works")[0];
    // It is there without data, as no node runs here
    let keys = OxiaKeys::connect(options("users"), None).await.expect("connects");
    let put = ouroblob_meta::KeyPut { key: "a/b".to_owned(), ..Default::default() };
    keys.put(put).await.expect("works").expect("without a condition");
    let (is_done, told) = forget(&["users"]);
    assert!(!is_done && told.contains("--delete-data"), "{told}");
    let (is_done, told) = forget(&["users", "--delete-data", "--delete-keys"]);
    assert!(!is_done && told.contains("a program uses it"), "{told}");
    user.close().await.expect("closes it");
    let (is_done, told) = forget(&["users", "--delete-data"]);
    assert!(!is_done && told.contains("still has keys"), "{told}");
    assert_eq!(meta.namespace_list().await.expect("works"), [id]);

    let (is_done, told) = forget(&["users", "--delete-data", "--delete-keys"]);
    assert!(is_done && told.contains(&id.to_string()), "{told}");
    assert!(meta.namespace_list().await.expect("works").is_empty());
    assert!(meta.namespace_keys(id).await.expect("works").is_none());
    assert!(namespace_given_up(&meta, id).await.expect("works"));
    assert!(meta.namespaces_are_whole(&[id].into()).await.expect("works"), "it isn't lost");

    // Its name can be used again, and has nothing of before
    assert_ne!(namespace_open(&meta, &keys, "users").await.expect("opens it"), id);
    let place = ouroblob_meta::KeyPlace::default();
    let found = keys.get("a/b", ouroblob_meta::Nearest::Equal, &place).await.expect("works");
    assert_eq!(found, None);
    keys.close().await.expect("closes it");

    // One that Oxia doesn't have any more
    let gone = ouroblob_meta::MemoryNamespace::new(ouroblob_meta::KeyOrder::Natural).connect("a");
    let id = namespace_open(&meta, &gone, "gone").await.expect("opens it");
    let (is_done, told) = forget(&["gone", "--delete-data"]);
    assert!(!is_done && told.contains("nobody can tell"), "{told}");
    let (is_done, told) = forget(&["gone", "--delete-data", "--delete-keys"]);
    assert!(is_done && told.contains(&id.to_string()), "{told}");
    meta.close().await.expect("closes it");
}
