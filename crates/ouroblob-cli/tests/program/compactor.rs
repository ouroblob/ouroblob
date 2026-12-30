use ouroblob_test_oxia::address;
use rustix::process::Signal;

use crate::process::Node;

fn config(more: &str) -> String {
    format!("oxia = {{ address = \"{}\", namespace = \"default\" }}\n{more}", address())
}

#[test]
fn test_one_compactor_works_until_a_signal_ends_it_and_then_the_next() {
    let mut first = Node::start_compactor(&config(""));
    first.wait_for("this is the compactor now");
    // Of the first round
    first.wait_for("read 0 volumes");
    let mut second = Node::start_compactor(&config(""));
    second.wait_for("another process is the compactor");
    first.signal(Signal::TERM);
    first.wait_for("stop, as a signal says");
    assert_eq!(first.exit().code(), Some(0));
    second.wait_for("this is the compactor now");
    second.signal(Signal::TERM);
    assert_eq!(second.exit().code(), Some(0));
}

#[test]
fn test_a_compactor_that_would_lose_data_does_not_start() {
    let mut compactor = Node::start_compactor(&config("min_age = \"1h\"\n"));
    compactor.wait_for("`min_age` must be at least `24h`");
    assert_eq!(compactor.exit().code(), Some(1));
}
