//! They need Docker, for an Oxia server.

use std::fs::File;
use std::net::TcpListener;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use ::oxia::OxiaClient;
use ::oxia::OxiaError;
use compio::runtime::Runtime;
use ouroblob_meta::Meta;
use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::OxiaTls;
use ouroblob_meta::OxiaToken;
use ouroblob_shelf::Directory;
use ouroblob_shelf::FileSystem;
use ouroblob_shelf::Shelf;
use ouroblob_test_oxia::Secured;
use ouroblob_test_oxia::address;
use ouroblob_test_oxia::secured;
use rustix::process::Signal;
use rustix::pty::OpenptFlags;
use rustix::pty::grantpt;
use rustix::pty::openpt;
use rustix::pty::ptsname;
use rustix::pty::unlockpt;

use crate::client::Client;
use crate::client::assert_stopped;
use crate::client::free_address;
use crate::metrics::get;
use crate::process::Node;
use crate::process::program;

/// Starts a node that needs no mounted disks.
fn start(id: u64, dir: &Path) -> Node {
    start_with(id, dir, "allow_unmounted = true")
}

/// Starts a node, in the only namespace of a standalone server.
fn start_with(id: u64, dir: &Path, more: &str) -> Node {
    Node::start(&config(id, dir, more))
}

fn config(id: u64, dir: &Path, more: &str) -> String {
    let oxia = format!("{{ address = \"{}\", namespace = \"default\" }}", address());
    format!("id = {id}\noxia = {oxia}\ndir = {dir:?}\n{more}\n")
}

/// Which of the keys are in Oxia.
async fn present<const N: usize>(client: &OxiaClient, keys: [&str; N]) -> [bool; N] {
    let mut present = [false; N];
    for (key, present) in keys.iter().zip(&mut present) {
        *present = match client.get(*key).await {
            Ok(_) => true,
            Err(OxiaError::KeyNotFound) => false,
            Err(error) => panic!("{error}"),
        };
    }
    present
}

/// The id of the shelf that a node opens next.
fn opened(node: &Node, dir: &str) -> u64 {
    let opened = node.wait_for("opened the shelf");
    assert!(opened.contains(dir), "{opened}");
    opened.rsplit_once("shelf=").expect("the id").1.parse().expect("a number")
}

#[compio::test]
async fn test_a_disk_keeps_its_id_and_is_free_after_a_clean_stop() {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    if let Err(error) = FileSystem::disk(&Directory::open(temp.path()).await.expect("opens it")).await {
        // As in some containers
        return eprintln!("skipped: {error}");
    }
    let client = OxiaClient::builder().service_address(address()).build().await.expect("connects");
    std::fs::create_dir(temp.path().join("disk1")).expect("creates it");

    let address = free_address();
    let serve = format!("allow_unmounted = true\nserver.listen = \"{address}\"");
    let mut last = None;
    let mut chunks = Vec::new();
    for _ in 0..2 {
        let mut node = start_with(1, temp.path(), &serve);
        let id = opened(&node, "disk1");
        assert_eq!(*last.get_or_insert(id), id);
        node.wait_for("the node runs");

        let uuid = Shelf::uuid_find(&Directory::open(temp.path().join("disk1")).await.expect("opens it"))
            .await
            .expect("reads it")
            .expect("has one");
        let (disk, shelf) = (format!("shelf:{uuid}"), format!("shelf:online:{id:020}"));
        let keys = [disk.as_str(), "node:online:00000000000000000001", shelf.as_str()];
        assert_eq!(present(&client, keys).await, [true, true, true]);
        let user = Client::connect(&address).await;
        let (chunk, acks) = user.write().await;
        chunks.push(chunk);
        for chunk in &chunks {
            user.check(*chunk).await;
        }
        node.signal(Signal::TERM);
        assert_stopped(acks).await;
        assert_eq!(node.exit().code(), Some(0));
        assert_eq!(present(&client, keys).await, [true, false, false]);
    }

    // It can also move while a node runs, and that must let go of it for that
    let node = start(1, temp.path());
    assert_eq!(Some(opened(&node, "disk1")), last);
    std::fs::rename(temp.path().join("disk1"), temp.path().join("disk2")).expect("moves it");
    node.wait_for("gone");
    assert_eq!(Some(opened(&node, "disk2")), last);
}

#[compio::test]
async fn test_a_shelf_is_drained_and_used_again_while_its_node_runs() {
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).expect("a temporary directory");
    if let Err(error) = FileSystem::disk(&Directory::open(temp.path()).await.expect("opens it")).await {
        return eprintln!("skipped: {error}");
    }
    std::fs::create_dir(temp.path().join("disk1")).expect("creates it");
    let node = start(8, temp.path());
    let shelf = opened(&node, "disk1").to_string();
    node.wait_for("the node runs");

    // Any config with the address of Oxia will do
    let config = temp.path().join("any.toml");
    let oxia = format!("id = 1\n[oxia]\naddress = \"{}\"\nnamespace = \"default\"", address());
    std::fs::write(&config, oxia).expect("writes it");
    let run = |verb: &str, more: &[&str]| {
        let output = program().arg(verb).arg(&config).args(more).output().expect("runs");
        eprintln!("{output:?}");
        (output.status.success(), String::from_utf8(output.stdout).expect("text"))
    };
    let state = || {
        let (_, list) = run("shelves", &[]);
        let mut lines = list.lines().map(|line| line.split_whitespace().collect::<Vec<_>>());
        lines.find(|line| line[0] == shelf).expect("it is listed")[1].to_owned()
    };
    assert_eq!(state(), "active");
    assert!(run("drain", &["node", "8"]).0);
    assert_eq!(state(), "draining");
    node.wait_for("the state of the shelf has changed");
    assert!(!run("forget", &[&shelf]).0);
    assert!(run("undrain", &["shelf", &shelf]).0);
    assert_eq!(state(), "active");
    node.wait_for("the state of the shelf has changed");
}

#[test]
fn test_a_directory_without_a_disk_is_left_alone() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let node = start_with(3, temp.path(), "");
    assert!(node.may_open_all_files());
    node.wait_for("no disk is mounted in it");
    node.wait_for("the node runs");
    let dir = temp.path().join("disk1");
    std::fs::create_dir(&dir).expect("creates it");
    node.wait_for("disk1 is not a mount point. Is its disk mounted?");
    assert_eq!(std::fs::read_dir(dir).expect("lists it").count(), 0);
}

#[test]
fn test_a_node_whose_address_is_taken_ends_and_gives_up_its_id() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let serve = format!("server.listen = \"{}\"", taken.local_addr().expect("its address"));
    let mut node = start_with(6, Path::new("/missing"), &serve);
    node.wait_for("ouroblob: can't serve the clients");
    assert_eq!(node.exit().code(), Some(1));
    let node = start(6, Path::new("/missing"));
    assert!(!node.wait_for("n").contains("another process"));
    node.wait_for("the node runs");
}

#[test]
fn test_after_a_crash_a_node_waits_until_its_session_has_ended() {
    let mut node = start(2, Path::new("/missing"));
    node.wait_for("the node runs");
    node.signal(Signal::KILL);
    node.exit();

    let node = start(2, Path::new("/missing"));
    node.wait_for("another process runs as node 2");
    node.wait_for("the node runs");
}

#[test]
fn test_two_nodes_with_the_same_id() {
    let first = start(4, Path::new("/missing"));
    first.wait_for("the node runs");
    let mut second = start(4, Path::new("/missing"));
    second.wait_for("another process runs as node 4");
    let mut stopped = start(4, Path::new("/missing"));
    stopped.wait_for("another process runs as node 4");
    stopped.signal(Signal::TERM);
    assert_eq!(stopped.exit().code(), Some(0));

    // It has told once why it waits, and then why it ends
    let last = second.wait_for("");
    assert_eq!(last, "ouroblob: another process runs as node 4");
    assert_eq!(second.exit().code(), Some(1));
}

/// A terminal that closes when this is dropped.
struct Terminal(OwnedFd);

impl Terminal {
    fn open() -> Self {
        let terminal =
            openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).expect("opens it");
        grantpt(&terminal).expect("may use it");
        unlockpt(&terminal).expect("may use it");
        Self(terminal)
    }

    /// What a program in it has.
    fn inside(&self) -> File {
        let name = ptsname(&self.0, Vec::new()).expect("it has a name").into_string().expect("text");
        File::open(name).expect("opens it")
    }
}

#[compio::test]
async fn test_a_closed_terminal_leaves_no_claim() {
    let client = OxiaClient::builder().service_address(address()).build().await.expect("connects");
    let terminal = Terminal::open();
    let mut program = program();
    program.stdin(terminal.inside());
    let mut node = Node::start_as(program, &config(5, Path::new("/missing"), "allow_unmounted = true"));
    node.wait_for("the node runs");
    let keys = ["node:online:00000000000000000005"];
    assert_eq!(present(&client, keys).await, [true]);
    // Somebody has changed the config
    node.signal(Signal::HUP);
    node.wait_for("has the keys, secrets and certificates");
    drop(terminal);
    node.signal(Signal::HUP);
    node.wait_for("stop, as a signal says");
    // Both the shell and the kernel can send one
    node.signal(Signal::HUP);
    assert_eq!(node.exit().code(), Some(0));
    assert_eq!(present(&client, keys).await, [false]);
}

#[test]
fn test_programs_show_a_certificate_and_a_token_to_oxia() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let oxia = secured();
    let file = |name: &str, content: &str| {
        let path = temp.path().join(name);
        std::fs::write(&path, content).expect("writes it");
        format!("\"${{file:{}}}\"", path.display())
    };
    let token = file("token", Secured::TOKEN);
    let config = |token: &str| {
        format!(
            "[oxia]\naddress = \"{}\"\nnamespace = \"default\"\n{token}\n\
             [oxia.tls]\nca = {}\ncertificate = {}\nkey = {}\n",
            oxia.address(),
            file("ca.crt", &oxia.ca),
            file("tls.crt", &oxia.certificate),
            file("tls.key", &oxia.key)
        )
    };
    let path = temp.path().join("oxia.toml");
    let status = |config: &str| {
        std::fs::write(&path, config).expect("writes it");
        let output = program().arg("status").arg(&path).output().expect("runs");
        let told = String::from_utf8([output.stdout, output.stderr].concat()).expect("text");
        (output.status.success(), told)
    };
    // The server needs a moment until it takes requests
    let end = Instant::now() + Duration::from_secs(60);
    let with_token = config(&format!("token = {token}"));
    loop {
        let (is_done, told) = status(&with_token);
        assert!(!is_done, "there is no cluster yet: {told}");
        if told.contains("there is no cluster") {
            break;
        }
        assert!(Instant::now() < end, "{told}");
        std::thread::sleep(Duration::from_millis(200));
    }
    let (is_done, told) = status(&config(""));
    assert!(!is_done && !told.contains("panicked"), "{told}");

    // A program that runs takes a new token from the file
    let listen = free_address();
    let compactor = Node::start_compactor(&format!("metrics.listen = \"{listen}\"\n{with_token}"));
    compactor.wait_for("wait for the first node");
    let options = OxiaOptions {
        namespace: "default".to_owned(),
        token: Some(OxiaToken::new(Secured::TOKEN)),
        tls: Some(OxiaTls {
            ca: Some(oxia.ca.clone()),
            identity: Some((oxia.certificate.clone(), oxia.key.clone())),
        }),
        ..OxiaOptions::new(oxia.address())
    };
    let begin = async { OxiaMeta::connect_or_create(options).await?.close().await };
    Runtime::new().expect("a runtime").block_on(begin).expect("Oxia works");
    compactor.wait_for("this is the compactor now");
    let page = get(&listen, "/metrics").1;
    assert!(page.contains("ouroblob_certificate_ends_timestamp_seconds{certificate=\"oxia\"} "), "{page}");
    let (is_done, told) = status(&with_token);
    assert!(is_done, "{told}");
    file("token", Secured::WRONG_TOKEN);
    compactor.signal(Signal::HUP);
    compactor.wait_for("has the keys, secrets and certificates that the config has now");
}
