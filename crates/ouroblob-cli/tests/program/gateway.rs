use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;

use ouroblob_test_oxia::address;
use rustix::process::Signal;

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
    let mut gateway = Node::start_gateway(&config(&listen, address()));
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
    let mut gateway = Node::start_gateway(&config(&listen, address()));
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
    gateway.wait_for("gateway.toml: line 1: missing field `gateway`");
    assert_eq!(gateway.exit().code(), Some(1));
}
