use std::fs;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::process::Command;

use rustix::process::Signal;

use crate::client::cluster_address;
use crate::client::free_address;
use crate::process::Node;

/// Nobody listens there.
const NOBODY: &str = "127.0.0.1:1";

/// Returns the config of a gateway that listens there.
fn config(listen: &str, oxia: &str) -> String {
    format!(
        "oxia = {{ address = \"{oxia}\", namespace = \"default\" }}\n[gateway]\nlisten = \"{listen}\"\n\
         threads = 2\n[[gateway.keys]]\naccess_key = \"key\"\nsecret_key = \"secret\"\n"
    )
}

#[test]
fn test_a_signal_ends_a_gateway_cleanly() {
    let listen = free_address();
    let mut gateway = Node::start_gateway(&config(&listen, cluster_address()));
    gateway.wait_for("the gateway runs");
    let mut stream = TcpStream::connect(&listen).expect("connects");
    stream.write_all(b"GET /-/healthy HTTP/1.1\r\nHost: a\r\n\r\n").expect("sends it");
    let mut answer = [0; 15];
    stream.read_exact(&mut answer).expect("it answers");
    assert_eq!(&answer, b"HTTP/1.1 200 OK");
    gateway.signal(Signal::TERM);
    gateway.wait_for("stop, as a signal says");
    assert_eq!(gateway.exit().code(), Some(0));
}

#[test]
fn test_a_signal_ends_a_gateway_that_waits_for_oxia() {
    let mut gateway = Node::start_gateway(&config(&free_address(), NOBODY));
    gateway.wait_for("wait for the cluster state");
    gateway.signal(Signal::TERM);
    assert_eq!(gateway.exit().code(), Some(0));
}

/// As after a crash of the last one.
#[test]
fn test_a_gateway_waits_a_moment_for_its_port() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let listen = taken.local_addr().expect("its address").to_string();
    let mut gateway = Node::start_gateway(&config(&listen, cluster_address()));
    gateway.wait_for("another process still listens there");
    drop(taken);
    gateway.wait_for("the gateway runs");
    gateway.signal(Signal::TERM);
    assert_eq!(gateway.exit().code(), Some(0));
}

/// Also while it waits.
#[test]
fn test_a_signal_ends_a_gateway_that_waits_for_its_port() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let listen = taken.local_addr().expect("its address").to_string();
    let mut gateway = Node::start_gateway(&config(&listen, NOBODY));
    gateway.wait_for("another process still listens there");
    gateway.signal(Signal::TERM);
    assert_eq!(gateway.exit().code(), Some(0));
}

#[test]
fn test_a_gateway_that_cannot_start_ends() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let listen = taken.local_addr().expect("its address").to_string();
    let mut gateway = Node::start_gateway(&config(&listen, NOBODY));
    gateway.wait_for(&format!("ouroblob: can't listen at {listen}: Address already in use"));
    assert_eq!(gateway.exit().code(), Some(1));

    let mut gateway = Node::start_gateway("[oxia]\naddress = \"oxia:6648\"\n");
    gateway.wait_for("gateway.toml: line 1: missing field `s3`");
    assert_eq!(gateway.exit().code(), Some(1));
}

/// Asks with a wrong signature of this key, and returns the code of the error: whether the key
/// is there.
fn code_of(listen: &str, access_key: &str) -> String {
    let time = Command::new("date").args(["-u", "+%Y%m%dT%H%M%SZ"]).output().expect("tells the time").stdout;
    let time = String::from_utf8(time).expect("text");
    let (time, date) = (time.trim(), &time[..8]);
    let mut stream = TcpStream::connect(listen).expect("connects");
    let request = format!(
        "GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\nx-amz-date: {time}\r\n\
         x-amz-content-sha256: UNSIGNED-PAYLOAD\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential={access_key}/{date}/us-east-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=00\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).expect("sends it");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("it answers");
    let code = answer.split("<Code>").nth(1).and_then(|rest| rest.split('<').next());
    code.unwrap_or_else(|| panic!("no code in {answer}")).to_owned()
}

#[test]
fn test_a_gateway_follows_its_config() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let key = temp.path().join("access-key");
    fs::write(&key, "first\n").expect("writes it");
    let listen = free_address();
    let from_file = format!("access_key = \"${{file:{}}}\"", key.display());
    let config = config(&listen, cluster_address()).replace("access_key = \"key\"", &from_file);
    let gateway = Node::start_gateway(&config);
    gateway.wait_for("the gateway runs");
    let (known, unknown) = ("SignatureDoesNotMatch", "InvalidAccessKeyId");
    assert_eq!(["first", "second"].map(|key| code_of(&listen, key)), [known, unknown]);

    // It hears at once that there is something new
    fs::write(&key, "second\n").expect("writes it");
    gateway.signal(Signal::HUP);
    gateway.wait_for("has the keys, secrets and certificates");
    assert_eq!(["first", "second"].map(|key| code_of(&listen, key)), [unknown, known]);

    // It goes on when that is wrong
    gateway.rewrite("[gateway]\n");
    gateway.signal(Signal::HUP);
    gateway.wait_for("goes on as before");
    assert_eq!(code_of(&listen, "second"), known);

    // It sees it by itself a bit later
    fs::write(&key, "third\n").expect("writes it");
    gateway.rewrite(&config);
    gateway.wait_for("has the keys, secrets and certificates");
    assert_eq!(["second", "third"].map(|key| code_of(&listen, key)), [unknown, known]);
}

#[test]
fn test_a_key_that_is_taken_away_is_gone_whatever_else_is_wrong() {
    let listen = free_address();
    let config = config(&listen, cluster_address());
    let gateway = Node::start_gateway(&config);
    gateway.wait_for("the gateway runs");
    assert_eq!(code_of(&listen, "key"), "SignatureDoesNotMatch");
    // Something else of the new config needs a restart
    let tls = "[gateway.tls]\ncertificate = \"-----BEGIN a\"\nkey = \"-----BEGIN b\"\n";
    gateway.rewrite(&format!("{}{tls}", config.replace("access_key = \"key\"", "access_key = \"new\"")));
    gateway.signal(Signal::HUP);
    gateway.wait_for("the new config");
    assert_eq!(code_of(&listen, "key"), "InvalidAccessKeyId");
}

#[test]
fn test_keys_that_cannot_be_read_stay_and_the_logs_say_so() {
    let listen = free_address();
    let config = config(&listen, cluster_address());
    let gateway = Node::start_gateway(&config);
    gateway.wait_for("the gateway runs");
    // No TOML, a key with a typo, and one whose file is missing
    for wrong in [
        "[[gateway.keys".to_owned(),
        config.replace("secret_key", "secret_keys"),
        config.replace("\"key\"", "\"${file:/missing/key}\""),
    ] {
        gateway.rewrite(&wrong);
        gateway.signal(Signal::HUP);
        gateway.wait_for("were taken out of the config still count");
        assert_eq!(code_of(&listen, "key"), "SignatureDoesNotMatch", "{wrong}");
    }
    // Each time that it looks, as long as it is so
    gateway.wait_for("were taken out of the config still count");
}
