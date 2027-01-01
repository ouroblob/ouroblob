use rustix::process::Signal;

use crate::client::cluster_address;
use crate::client::free_address;
use crate::metrics::get;
use crate::process::Node;
use crate::process::program;

fn config(more: &str) -> String {
    format!("oxia = {{ address = \"{}\", namespace = \"default\" }}\n{more}", cluster_address())
}

#[test]
fn test_one_compactor_works_until_a_signal_ends_it_and_then_the_next() {
    let listen = [free_address(), free_address()];
    let start = |listen| Node::start_compactor(&config(&format!("metrics.listen = \"{listen}\"\n")));
    let shows = |listen, line| {
        let page = get(listen, "/metrics").1;
        assert!(page.lines().any(|found| found == line), "{line} is not in\n{page}");
    };
    let mut first = start(&listen[0]);
    first.wait_for("this is the compactor now");
    // Of the first round
    first.wait_for("read 0 volumes");
    shows(&listen[0], "ouroblob_compactor_at_work 1");
    shows(&listen[0], "ouroblob_chunks_short 0");
    let mut second = start(&listen[1]);
    second.wait_for("another process is the compactor");
    shows(&listen[1], "ouroblob_compactor_at_work 0");
    assert_eq!(get(&listen[1], "/-/ready").0, 200);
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

#[test]
fn test_the_last_check_is_told() {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let path = temp.path().join("any.toml");
    // Any config will do that says where Oxia is
    std::fs::write(&path, format!("id = 1\n{}", config(""))).expect("writes it");
    let output = program().arg("check").arg(&path).output().expect("runs");
    let text = String::from_utf8(output.stdout).expect("text");
    assert!(output.status.success() && text.starts_with("SHELF    BEGUN"), "{text}");
}
