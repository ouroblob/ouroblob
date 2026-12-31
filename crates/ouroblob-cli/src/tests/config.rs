use std::fs;

use compio::runtime::Runtime;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;
use ouroblob_trust::Secrets;
use ouroblob_trust::TlsStep;
use rcgen::CertifiedKey;
use rcgen::KeyPair;
use rcgen::generate_simple_self_signed;

use super::*;
use crate::config_file::Access;

const SMALLEST: &str = "id = 1\noxia.address = \"oxia:6648\"\n";
const SECRET: &str = "cluster.secret = \"12345678901234567890123456789012\"\n";

/// Reads a file with that text. An error must name it.
fn read(text: &str) -> Result<Config, String> {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("node.toml");
    fs::write(&path, text).expect("writes it");
    Runtime::new().expect("starts").block_on(Config::read(&path)).map_err(|error| {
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
        reserve = "7%"

        [oxia]
        address = "oxia:6648"
        namespace = "blobs"
        "#,
    )
    .expect("reads it");
    let oxia = OxiaOptions { namespace: "blobs".into(), ..OxiaOptions::new("oxia:6648") };
    assert_eq!(config.oxia(), oxia);
    let node = NodeOptions {
        id: NodeId::new(7),
        zone: "a".into(),
        data_address: String::new(),
        replica_address: String::new(),
        dir: "/data".into(),
        allow_unmounted: true,
        reserve: Reserve::Percent(7),
    };
    assert_eq!(config.node(), node);
}

#[test]
fn test_what_may_be_left_out() {
    let config = read(SMALLEST).expect("reads it");
    assert_eq!(config.oxia().namespace, "ouroblob");
    assert_eq!(config.node().zone, "");
    assert_eq!(config.node().dir, Path::new("/ouroblob"));
    assert!(!config.node().allow_unmounted);
}

#[test]
fn test_how_much_of_a_disk_is_left_free() {
    let read = |reserve: &str| read(&SMALLEST.replace("id = 1", &format!("id = 1\nreserve = \"{reserve}\"")));
    for (text, expected) in
        [("0%", Reserve::Percent(0)), ("50%", Reserve::Percent(50)), ("200GiB", Reserve::Bytes(200 << 30))]
    {
        assert_eq!(read(text).expect(text).node().reserve, expected);
    }
    assert_eq!(self::read(SMALLEST).expect("reads it").node().reserve, Reserve::Default);
    for text in ["", "5", "51%", "+5%", "5.5%", "-1GiB", "5GB", "99999999999999999999GiB", "99999999999GiB"] {
        let error = read(text).expect_err(text);
        assert!(error.contains(&format!("wrong size `{text}`")), "{error}");
    }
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
        ("id = 1", "id = 1\nindex = 0", "only one of `id` and `index`"),
        ("id = 1", "index = -1", "expected u64"),
        ("id = 1", "id = 0", "nonzero"),
        ("oxia.address = \"oxia:6648\"", "", "missing field `oxia`"),
    ] {
        let error = read(&SMALLEST.replace(right, wrong)).expect_err(reason);
        assert!(error.contains(reason), "{error}");
    }
}

#[test]
fn test_an_index_instead_of_the_id() {
    let config = read(&SMALLEST.replace("id = 1", "index = 2")).expect("reads it");
    assert_eq!(config.node().id, NodeId::new(3));
}

#[test]
fn test_what_an_address_can_be() {
    for address in ["localhost:6648", "oxia-0.my_ns.svc:1", "10.0.0.1:65535", "[::1]:6648", "[fd00::a:1]:80"]
    {
        let config = read(&SMALLEST.replace("oxia:6648", address)).expect(address);
        assert_eq!(config.oxia().address, address);
    }
}

#[test]
fn test_what_an_address_must_not_be() {
    for address in [
        "",
        "localhost",
        "localhost:",
        "localhost:0",
        "localhost:+6648",
        "localhost:65536",
        "localhost:oxia",
        "localhost:6648/",
        ":6648",
        "a:b:6648",
        "http://localhost:6648",
        "http://localhost",
        "local host:6648",
        " localhost:6648",
        "::1",
        "::1:6648",
        "[::1]",
        "[]:6648",
        "[::1:6648",
        "[localhost]:6648",
    ] {
        let error = read(&SMALLEST.replace("oxia:6648", address)).expect_err(address);
        assert!(error.contains(&format!("wrong address `{address}`, expected a host and a port")), "{error}");
        assert!(error.contains("line 2"), "{error}");
    }
}

#[test]
fn test_where_users_reach_a_node() {
    let read_server = |server: &str| read(&format!("{SMALLEST}[server]\n{server}\n"));
    let name = format!("{}:7000", uname().nodename().to_string_lossy());
    for (server, address) in [
        ("listen = \"10.0.0.1:7000\"", "10.0.0.1:7000"),
        ("listen = \"0.0.0.0:7000\"", &name),
        ("listen = \"[::]:7000\"", &name),
        ("listen = \"0.0.0.0:7000\"\nadvertise = \"node-1.nodes:80\"", "node-1.nodes:80"),
    ] {
        let config = read_server(server).expect(server);
        assert_eq!(config.node().data_address, address);
        assert!(config.server().expect("it serves").slots.get() > 0);
    }
    let options =
        read_server("listen = \"[::1]:7000\"\nslots = 3").expect("reads it").server().expect("it serves");
    assert_eq!(
        (options.listen, options.slots.get(), options.sync),
        ("[::1]:7000".parse().expect("one"), 3, false)
    );
    let options = read_server("listen = \"[::1]:7000\"\nsync = true").expect("reads it").server();
    assert!(options.expect("it serves").sync);

    let config = read(SMALLEST).expect("reads it");
    assert_eq!((config.server(), config.node().data_address.as_str()), (None, ""));
    for server in [
        "",
        "listen = \"7000\"",
        "listen = \"localhost:7000\"",
        "listen = \"0.0.0.0:0\"",
        "listen = \"0.0.0.0:7000\"\nadvertise = \"node\"",
        "listen = \"0.0.0.0:7000\"\nslots = 0",
    ] {
        read_server(server).expect_err(server);
    }
}

#[test]
fn test_where_other_nodes_reach_a_node() {
    let read_server =
        |server: &str| read(&format!("{SMALLEST}{SECRET}[server]\nlisten = \"10.0.0.1:7000\"\n{server}\n"));
    let name = format!("{}:7001", uname().nodename().to_string_lossy());
    for (server, listen, address) in [
        ("", None, ""),
        ("internal_listen = \"10.0.0.1:7001\"", Some("10.0.0.1:7001"), "10.0.0.1:7001"),
        ("internal_listen = \"[::]:7001\"", Some("[::]:7001"), &name),
        ("internal_listen = \"0.0.0.0:7001\"\ninternal_advertise = \"n1:1\"", Some("0.0.0.0:7001"), "n1:1"),
    ] {
        let config = read_server(server).expect(server);
        assert_eq!(config.node().replica_address, address);
        let listen = listen.map(|listen| listen.parse().expect("an address"));
        assert_eq!(config.server().expect("it serves").internal_listen, listen);
    }
    for server in ["internal_listen = \"0.0.0.0:0\"", "internal_advertise = \"n1:1\""] {
        read_server(server).expect_err(server);
    }
}

#[test]
fn test_other_nodes_are_served_only_with_a_secret() {
    let server = "server = { listen = \"10.0.0.1:7000\", internal_listen = \"10.0.0.1:7001\" }\n";
    let error = read(&format!("{SMALLEST}{server}")).expect_err("everybody could delete data");
    assert!(error.contains("needs the `secret` of the `cluster`"), "{error}");
    for (cluster, is_insecure) in [
        (SECRET, false),
        ("cluster.insecure_internal = true\n", true),
        (&format!("{SECRET}cluster.old_secret = \"\"\n"), false),
        (&format!("{SECRET}cluster.old_secret = \"{}\"\n", "b".repeat(32)), false),
    ] {
        let config = read(&format!("{SMALLEST}{cluster}{server}")).expect(cluster);
        assert_eq!(config.trust().expect("it is right").secrets().insecure, is_insecure);
        assert!(!format!("{config:?}").contains("1234567890"), "{config:?}");
    }
    for (cluster, reason) in [
        ("cluster.secret = \"short\"\n", "32 characters or more"),
        (&format!("{SECRET}cluster.old_secret = \"short\"\n"), "32 characters or more"),
        (&format!("cluster.old_secret = \"{}\"\n", "b".repeat(32)), "needs a `secret`"),
        ("cluster.secrets = []\n", "unknown field `secrets`"),
    ] {
        let error = read(&format!("{SMALLEST}{cluster}")).expect_err(cluster);
        assert!(error.contains(reason), "{error}");
    }
}

#[test]
fn test_certificates_are_what_is_in_their_files() {
    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(["node-1".to_owned()]).expect("makes it");
    let temp = tempfile::tempdir().expect("a temporary directory");
    let tls = |certificate: &str, key: &str| {
        let [cert_path, key_path] = [("a.crt", certificate), ("a.key", key)].map(|(name, text)| {
            let path = temp.path().join(name);
            fs::write(&path, text).expect("writes it");
            format!("\"${{file:{}}}\"", path.display())
        });
        format!("{SMALLEST}[cluster.tls]\nca = {cert_path}\ncertificate = {cert_path}\nkey = {key_path}\n")
    };
    let (cert, key) = (cert.pem(), signing_key.serialize_pem());
    let config = read(&tls(&cert, &key)).expect("reads it");
    assert!(config.trust().expect("they belong together").tls_step().is_some());
    let config = read(&tls(&cert, &KeyPair::generate().expect("a key").serialize_pem())).expect("reads it");
    let error = config.trust().expect_err("it is another key").to_string();
    assert!(error.contains("wrong certificates"), "{error}");
    let error = read(&tls("/a.crt", &key)).expect_err("it is a path");
    assert!(error.contains("such as `${file:/path}`"), "{error}");
    assert!(read(SMALLEST).expect("reads it").trust().expect("it is right").tls_step().is_none());
}

#[test]
fn test_a_missing_file_is_an_error() {
    let error = Runtime::new()
        .expect("starts")
        .block_on(Config::read(Path::new("/missing/node.toml")))
        .expect_err("it is missing")
        .to_string();
    assert!(error.contains("/missing/node.toml"), "{error}");
}

#[test]
fn test_variables_of_the_environment() {
    // Cargo sets it for each test
    let config = read(&format!("{SMALLEST}zone = \"${{CARGO_PKG_NAME}}\"")).expect("reads it");
    assert_eq!(config.node().zone, "ouroblob-cli");
    let error = read(&format!("{SMALLEST}zone = \"${{MISSING_ZONE}}\"")).expect_err("it is missing");
    assert!(error.contains("`${MISSING_ZONE}` must name a variable"), "{error}");
}

#[test]
fn test_a_file_with_a_secret() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("secret");
    let text = format!("{SMALLEST}cluster.secret = \"${{file:{}}}\"", path.display());
    let error = read(&text).expect_err("it is missing");
    assert!(error.contains("or a file"), "{error}");
    fs::write(&path, format!("{}\n", "s".repeat(32))).expect("writes it");
    let secrets = read(&text).expect("reads it").trust().expect("it is right").secrets();
    assert_eq!(secrets.secret, Some("s".repeat(32)));
}

#[test]
fn test_tls_begins_only_with_a_restart() {
    let trust = read(&format!("{SMALLEST}{SECRET}")).expect("reads it").trust().expect("it is right");
    let new = read(&format!("{SMALLEST}cluster.secret = \"{}\"\n", "n".repeat(32))).expect("reads it");
    new.apply(&trust, &new.oxia()).expect("there is nothing to change");

    let CertifiedKey { cert, signing_key } =
        generate_simple_self_signed(["node-1".to_owned()]).expect("makes it");
    let (cert, key) = (cert.pem(), signing_key.serialize_pem());
    let tls = read(&format!(
        "{SMALLEST}[cluster.tls]\nca = '''{cert}'''\ncertificate = '''{cert}'''\nkey = '''{key}'''"
    ));
    let tls = tls.expect("reads it");
    let encrypted = tls.trust().expect("it is right");
    tls.apply(&encrypted, &tls.oxia()).expect("it stays encrypted");
    for (config, trust) in [(&tls, &trust), (&new, &encrypted)] {
        let error =
            config.apply(trust, &config.oxia()).expect_err("they would talk past each other").to_string();
        assert!(error.contains("only with a restart"), "{error}");
    }
    for (step, meant) in [("accept-both", TlsStep::AcceptBoth), ("use", TlsStep::Use)] {
        let next = read(&format!(
            "{SMALLEST}[cluster.tls]\nca = '''{cert}'''\ncertificate = '''{cert}'''\nkey = '''{key}'''\nstep = \"{step}\""
        ));
        let next = next.expect("reads it");
        assert_eq!(next.trust().expect("it is right").tls_step(), Some(meant));
        _ = next.apply(&encrypted, &next.oxia()).expect_err("it is another step");
    }
}

#[test]
fn test_how_oxia_is_reached_and_what_of_it_can_change() {
    let certificate = generate_simple_self_signed(["oxia".to_owned()]).expect("makes it").cert.pem();
    let read = |rest: &str| read(&format!("id = 1\n[oxia]\naddress = \"oxia:6648\"\n{rest}"));
    let trust = Trust::new(Secrets::default());
    let plain = read("").expect("reads it");
    assert_eq!((plain.oxia().token, plain.oxia().tls), (None, None));

    let first = read("token = \"first\"\n[oxia.tls]\n").expect("reads it");
    let running = first.oxia();
    assert_eq!(running.tls, Some(OxiaTls::default()));
    assert!(!format!("{first:?} {running:?}").contains("first"));
    let second = read("token = \"second\"\n[oxia.tls]\n").expect("reads it");
    second.apply(&trust, &running).expect("only the token has changed");
    assert_eq!(running.token, Some(OxiaToken::new("second")));

    let ca = read(&format!("token = \"third\"\n[oxia.tls]\nca = '''{certificate}'''")).expect("reads it");
    for wrong in [&ca, &plain] {
        let error = wrong.apply(&trust, &running).expect_err("the connection stays").to_string();
        assert!(error.contains("only with a restart"), "{error}");
    }
    // The token is used all the same
    assert_eq!(running.token, Some(OxiaToken::new("third")));

    for (wrong, reason) in [
        ("token = \"\"", "is empty"),
        ("token = \"a b-secret\"", "can't be sent"),
        ("token = 7", "expected a string"),
        ("tls = { ca = \"/ca.crt\" }", "a PEM file"),
        (&*format!("tls = {{ certificate = '''{certificate}''' }}"), "needs its `key`"),
    ] {
        let error = read(wrong).expect_err(wrong);
        assert!(error.contains(reason) && !error.contains("b-secret"), "{error}");
    }
}

#[test]
fn test_a_secret_counts_no_longer_whatever_else_is_wrong() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("node.toml");
    let trust = read(&format!("{SMALLEST}{SECRET}")).expect("reads it").trust().expect("it is right");
    let apply = |text: &str| {
        fs::write(&path, text).expect("writes it");
        let access = Runtime::new().expect("starts").block_on(Access::read(&path))?;
        access.apply(&trust)
    };
    let new = |letter: &str| Some(letter.repeat(32));
    // Something else is wrong: a field that nobody knows, and files that are missing
    let rest = "shelf = 1\n[cluster.tls]\nca = \"${file:/missing/ca}\"\nkey = 1\n";
    apply(&format!("cluster.secret = \"{}\"\n{rest}", "n".repeat(32)).replace("[cluster.tls]", "[tls]"))
        .expect("applies");
    assert_eq!(trust.secrets().secret, new("n"));
    apply(&format!(
        "[cluster]\nsecret = \"{}\"\n[cluster.tls]\nca = \"${{file:/missing/ca}}\"\n",
        "m".repeat(32)
    ))
    .expect("applies");
    assert_eq!(trust.secrets().secret, new("m"));
    // What can't be read changes nothing
    for wrong in [
        "[cluster",
        "cluster.secret = \"${file:/missing/secret}\"",
        "cluster.secret = 7",
        "cluster.secrets = \"a\"",
        "cluster.secret = \"short\"",
    ] {
        apply(wrong).expect_err(wrong);
        assert_eq!(trust.secrets().secret, new("m"), "{wrong}");
    }
    // It has none any more
    apply("id = 1").expect("applies");
    assert!(!trust.secrets().can_guard());
}
