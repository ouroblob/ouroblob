use super::*;

const SMALLEST: &str = "id = 1\ndir = \"/data\"\noxia.address = \"oxia:6648\"\n";

/// Reads a file with that text. An error must name it.
fn read(text: &str) -> Result<Config, String> {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("node.toml");
    fs::write(&path, text).expect("writes it");
    Config::read(&path).map_err(|error| {
        let error = error.to_string();
        assert!(error.contains(&path.display().to_string()), "{error}");
        error
    })
}

#[test]
fn test_a_config_with_everything() {
    let config = read(
        r#"
        id = 7
        zone = "a"
        dir = "/data"
        allow_unmounted = true

        [oxia]
        address = "oxia:6648"
        namespace = "blobs"
        "#,
    )
    .expect("reads it");
    let oxia = OxiaOptions { namespace: "blobs".into(), ..OxiaOptions::new("oxia:6648") };
    assert_eq!(config.oxia(), oxia);
    let node =
        NodeOptions { id: NodeId::new(7), zone: "a".into(), dir: "/data".into(), allow_unmounted: true };
    assert_eq!(config.node(), node);
}

#[test]
fn test_what_may_be_left_out() {
    let config = read(SMALLEST).expect("reads it");
    assert_eq!(config.oxia().namespace, "ouroblob");
    assert_eq!(config.node().zone, "");
    assert!(!config.node().allow_unmounted);
}

#[test]
fn test_what_a_config_must_not_have() {
    for (line, reason) in [
        ("shelf = 1", "unknown field `shelf`"),
        ("oxia.adress = \"oxia:6648\"", "unknown field `adress`"),
        ("id = 2", "duplicate key"),
        ("[[shelves]]\ndir = \"/data/disk1\"", "unknown field `shelves`"),
    ] {
        let error = read(&format!("{SMALLEST}{line}\n")).expect_err(line);
        assert!(error.contains(reason), "{error}");
    }
}

#[test]
fn test_what_a_config_must_have() {
    for (right, wrong, reason) in [
        ("id = 1", "", "missing field `id`"),
        ("id = 1", "id = 0", "nonzero"),
        ("dir = \"/data\"", "", "missing field `dir`"),
        ("oxia.address = \"oxia:6648\"", "", "missing field `oxia`"),
    ] {
        let error = read(&SMALLEST.replace(right, wrong)).expect_err(reason);
        assert!(error.contains(reason), "{error}");
    }
}

#[test]
fn test_a_missing_file_is_an_error() {
    let error = Config::read(Path::new("/missing/node.toml")).expect_err("it is missing").to_string();
    assert!(error.contains("/missing/node.toml"), "{error}");
}
