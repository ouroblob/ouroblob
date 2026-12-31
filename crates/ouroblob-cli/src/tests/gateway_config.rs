use std::fs;

use compio::runtime::Runtime;

use super::*;

const SMALLEST: &str = r#"
    oxia.address = "oxia:6648"
    [s3]
    listen = "0.0.0.0:9000"
    [[s3.keys]]
    access_key = "a"
    secret_key = "b"
    "#;

fn read(text: &str) -> Result<GatewayConfig, String> {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("gateway.toml");
    fs::write(&path, text).expect("writes it");
    Runtime::new().expect("starts").block_on(GatewayConfig::read(&path)).map_err(|error| error.to_string())
}

#[test]
fn test_what_may_be_left_out() {
    let config = read(SMALLEST).expect("reads it");
    assert_eq!((config.oxia().namespace.as_str(), config.zone()), ("ouroblob", ""));
    let server = config.server();
    assert_eq!(server.address, "0.0.0.0:9000".parse().expect("an address"));
    assert_eq!((server.domain, server.region, server.threads), (None, None, None));
    assert_eq!(server.keys, [AccessKey::new("a", "b")]);
}

#[test]
fn test_a_config_with_everything() {
    let listen = "listen = \"0.0.0.0:9000\"";
    let more = format!(
        "{listen}\ndomain = \"s3.example.com\"\nregion = \"home\"\nthreads = 3\nmax_connections = 100\nbuffer_mib = 64"
    );
    // Cargo sets it for each test
    let second = "[[s3.keys]]\naccess_key = \"c\"\nsecret_key = \"${CARGO_PKG_NAME}\"\n";
    let text = format!("zone = \"a\"\n{}\n{second}", SMALLEST.replace(listen, &more));
    let config = read(&text).expect("reads it");
    assert_eq!(config.zone(), "a");
    let server = config.server();
    assert_eq!((server.domain.as_deref(), server.region.as_deref()), (Some("s3.example.com"), Some("home")));
    assert_eq!((server.threads.map(NonZeroUsize::get), server.max_connections), (Some(3), 100));
    assert_eq!(config.buffers().limit(), 64 << 20);
    assert_eq!(server.keys[1].secret_key, "ouroblob-cli");
}

#[test]
fn test_wrong_configs() {
    for (right, wrong, reason) in [
        ("listen = \"0.0.0.0:9000\"", "", "missing field `listen`"),
        ("0.0.0.0:9000", "0.0.0.0:0", "port 0"),
        ("listen", "domain = \"\"\nlisten", "not be empty"),
        ("listen", "treads = 1\nlisten", "unknown field `treads`"),
        ("listen", "threads = 0\nlisten", "nonzero"),
        ("access_key = \"a\"", "access_key = \"\"", "can't be empty"),
        ("secret_key", "secret", "unknown field `secret`"),
        ("[[s3.keys]]", "[[s3.keys]]\naccess_key = \"a\"\nsecret_key = \"c\"\n[[s3.keys]]", "same"),
    ] {
        let error = read(&SMALLEST.replacen(right, wrong, 1)).expect_err(reason);
        assert!(error.contains(reason), "{error}");
    }
    let without = SMALLEST.split("[[").next().expect("the start");
    assert!(read(without).expect_err("it has no keys").contains("missing field `keys`"));
    assert!(read(&format!("{without}keys = []")).expect_err("it has no keys").contains("nobody"));
}

#[test]
fn test_the_secret_is_never_shown() {
    let config = read(&SMALLEST.replace("\"b\"", "\"hidden\"")).expect("reads it");
    assert!(!format!("{config:?} {:?}", config.server()).contains("hidden"));
    let error =
        read(&SMALLEST.replace("secret_key = \"b\"", "secret = \"hidden\"")).expect_err("it is wrong");
    assert!(error.contains("line 7: unknown field `secret`") && !error.contains("hidden"), "{error}");
}

#[test]
fn test_a_certificate_for_clients() {
    assert_eq!(read(SMALLEST).expect("reads it").server().certificate, None);
    let with_tls = SMALLEST
        .replace("[s3]", "[s3]\ntls = { certificate = \"-----BEGIN a\", key = \"-----BEGIN hidden\" }");
    let config = read(&with_tls).expect("reads it");
    assert!(!format!("{config:?}").contains("hidden"), "{config:?}");
    let certificate = config.server().certificate.expect("there is one");
    assert_eq!(
        (&*certificate.certificate, &*certificate.key),
        (&b"-----BEGIN a"[..], &b"-----BEGIN hidden"[..])
    );
    let error = read(&with_tls.replace("-----BEGIN a", "/a.crt")).expect_err("it is a path");
    assert!(error.contains("such as `${file:/path}`"), "{error}");
}

#[test]
fn test_what_a_key_can_do() {
    let config =
        read(&format!("{SMALLEST}read_only = true\nbuckets = [\"a\", \"logs-*\"]")).expect("reads it");
    let buckets = Some(vec!["a".into(), "logs-*".into()]);
    assert_eq!(config.server().keys, [AccessKey { read_only: true, buckets, ..AccessKey::new("a", "b") }]);
    for wrong in ["\"\"", "\"Logs\"", "\"a*b*\"", "\"a/b\""] {
        let error = read(&format!("{SMALLEST}buckets = [{wrong}]")).expect_err(wrong);
        assert!(error.contains("names of buckets"), "{error}");
    }
}

#[test]
fn test_no_error_has_a_part_of_a_secret() {
    // One in quotes, one that looks like a number, and one of the cluster
    let secrets = ["hidden/key+of-the-gateway", "73150948261730594", "0123456789abcdef0123456789abcdef"];
    let config = format!(
        "oxia.address = \"oxia:6648\"\n[s3]\nlisten = \"0.0.0.0:9000\"\n[[s3.keys]]\naccess_key = \"a\"\n\
         secret_key = \"{}\"\n[[s3.keys]]\naccess_key = \"b\"\nsecret_key = {}\nread_only = true\n\
         [cluster]\nsecret = \"{}\"\n",
        secrets[0], secrets[1], secrets[2]
    );
    let mut random = fastrand::Rng::with_seed(1);
    let words =
        ["\"", "'", "\n", "=", "[", "]", "#", ",", "x", "1", "true", "secret_key", "buckets", "read_only"];
    for round in 0..3000 {
        // What people do to a config: something is too much or missing
        let mut text = config.clone();
        for _ in 0..round.min(3) {
            let at = random.usize(..text.len());
            let end = text.len().min(at + random.usize(..12));
            text.replace_range(at..if random.bool() { end } else { at }, words[random.usize(..words.len())]);
        }
        if let Err(error) = read(&text) {
            let parts = secrets.iter().flat_map(|secret| secret.as_bytes().windows(8));
            let shown = parts.map(String::from_utf8_lossy).find(|part| error.contains(&**part));
            assert_eq!(shown, None, "{error}\nis what it says about\n{text}");
        }
    }
}

#[test]
fn test_a_read_from_the_archive_takes_no_longer_than_a_client_waits() {
    assert!(read(SMALLEST).expect("reads it").archive().is_none());
    let archive = "[archive]\nendpoint = \"https://s3.example.com\"\nbucket = \"cold\"\naccess_key = \"a\"\nsecret_key = \"b\"";
    let (options, prefix) =
        read(&format!("{SMALLEST}{archive}")).expect("reads it").archive().expect("there is one");
    assert_eq!((options.within, prefix.as_str()), (Duration::from_secs(12), "ouroblob/"));
    assert!(options.patience <= Duration::from_secs(4), "{:?}", options.patience);
}

#[test]
fn test_a_key_never_gets_the_rights_of_another_one() {
    // The config of one version, with the secret of the other
    let limited =
        SMALLEST.to_owned() + "[[s3.keys]]\naccess_key = \"b\"\nsecret_key = \"b\"\nread_only = true\n";
    let config = read(&format!("{limited}secret_is_for = \"b\"\n")).expect("they belong together");
    assert_eq!(config.server().keys.len(), 2);
    let error = read(&format!("{limited}secret_is_for = \"admin\"\n")).expect_err("it is another one");
    assert!(error.contains("belongs to another `access_key`"), "{error}");
}

#[test]
fn test_the_old_name_of_the_section_still_works() {
    let old = SMALLEST.replace("[s3", "[gateway");
    assert_eq!(read(&old), read(SMALLEST));
    let error =
        read(&format!("{SMALLEST}[gateway]\nlisten = \"0.0.0.0:9000\"\nkeys = []")).expect_err("it has both");
    assert!(error.contains("duplicate field"), "{error}");

    // Also for the keys alone, which it reads when the config changes
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("gateway.toml");
    for text in [&old, SMALLEST] {
        fs::write(&path, text).expect("writes it");
        let access = Runtime::new().expect("starts").block_on(Access::read(&path)).expect("reads it");
        let keys: Vec<Key> = access.keys().expect("they are there");
        assert_eq!(access_keys(&keys), [AccessKey::new("a", "b")]);
    }
}
