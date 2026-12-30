use std::net::TcpListener;
use std::process::Command;
use std::thread;
use std::time::Duration;

use rustix::process::Signal;

use crate::process::Node;

fn config(address: &str) -> String {
    format!("id = 1\ndir = \"/missing\"\noxia.address = \"{address}\"\n")
}

#[test]
fn test_a_wrong_config_ends_it() {
    let mut node = Node::start("id = 1\nname = \"a\"\n");
    let error = node.wait_for("unknown field `name`");
    assert!(error.contains("node.toml: line 2: "), "{error}");
    assert_eq!(node.exit().code(), Some(1));
}

#[test]
fn test_without_a_terminal_there_is_no_logo() {
    let node = Node::start(&config("127.0.0.1:1"));
    let first = node.wait_for("");
    // In some containers it can't
    assert!(first.contains("use") && first.contains("io_uring"), "{first}");
}

#[test]
fn test_a_signal_ends_it_while_it_waits_for_oxia() {
    for signal in [Signal::TERM, Signal::INT, Signal::HUP] {
        // Nobody listens there
        let mut node = Node::start(&config("127.0.0.1:1"));
        node.wait_for("wait for the cluster state");
        node.signal(signal);
        assert_eq!(node.exit().code(), Some(0));
    }
}

#[test]
fn test_a_signal_ends_it_while_oxia_does_not_answer() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let mut node = Node::start(&config(&listener.local_addr().expect("its address").to_string()));
    // One to see whether somebody listens, and that of the client
    let _connections = [(); 2].map(|()| listener.accept().expect("the node connects"));
    node.signal(Signal::TERM);
    assert_eq!(node.exit().code(), Some(0));
}

#[test]
fn test_a_node_can_outlive_its_terminal() {
    // Like `nohup`
    let mut shell = Command::new("sh");
    shell.args(["-c", "trap '' HUP; exec \"$0\" \"$@\"", env!("CARGO_BIN_EXE_ouroblob")]);
    shell.env_remove("RUST_LOG");
    let mut node = Node::start_as(shell, &config("127.0.0.1:1"));
    node.wait_for("wait for the cluster state");
    node.signal(Signal::HUP);
    thread::sleep(Duration::from_millis(500));
    assert!(node.runs());
    node.signal(Signal::TERM);
    assert_eq!(node.exit().code(), Some(0));
}
