//! They need Docker, for an Oxia server.

use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;

use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::IsCa;
use rcgen::KeyPair;
use rcgen::date_time_ymd;
use rustix::process::Signal;

use crate::client::cluster_address;
use crate::client::free_address;
use crate::process::Node;

/// Returns the status and the body of an answer.
pub fn get(address: &str, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).expect("connects");
    stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: a\r\n\r\n").as_bytes()).expect("sends it");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("it answers");
    let (head, body) = answer.split_once("\r\n\r\n").expect("it has a head");
    let status = head.split(' ').nth(1).expect("it has a status");
    (status.parse().expect("a number"), body.to_owned())
}

#[test]
fn test_nodes_and_gateways_show_how_they_are() {
    let oxia = format!("oxia = {{ address = \"{}\", namespace = \"default\" }}\n", cluster_address());
    let serves = format!("server.listen = \"{}\"\n", free_address());
    let gateway = format!(
        "[gateway]\nlisten = \"{}\"\nthreads = 1\n[[gateway.keys]]\naccess_key = \"key\"\nsecret_key = \"a\"\n",
        free_address()
    );
    type Start = fn(&str) -> Node;
    let programs: [(Start, String, &str, &str); 2] = [
        (
            Node::start,
            format!("id = 9\ndir = \"/missing\"\n{oxia}{serves}"),
            "the node runs",
            "ouroblob_claims_age_seconds ",
        ),
        (
            Node::start_gateway,
            format!("{oxia}{gateway}"),
            "the gateway runs",
            "ouroblob_gateway_requests_total{kind=\"get\",result=\"done\"} 0",
        ),
    ];
    for (start, config, started, line) in programs {
        let listen = free_address();
        let program = start(&format!("metrics.listen = \"{listen}\"\n{config}"));
        program.wait_for(started);
        assert_eq!(get(&listen, "/-/healthy").0, 200, "{started}");
        // A node without a disk is of no use
        let is_ready = started != "the node runs";
        assert_eq!(get(&listen, "/-/ready").0, if is_ready { 200 } else { 503 }, "{started}");
        let (status, page) = get(&listen, "/metrics");
        assert_eq!(status, 200);
        for line in [
            "ouroblob_info{version=",
            "ouroblob_io_uring ",
            "process_resident_memory_bytes ",
            "process_open_fds ",
            line,
        ] {
            assert!(page.lines().any(|found| found.starts_with(line)), "{line} is not in\n{page}");
        }
    }
}

#[test]
fn test_a_program_that_waits_for_the_cluster_is_not_ready() {
    let listen = free_address();
    let node =
        Node::start(&format!("id = 1\noxia.address = \"127.0.0.1:1\"\nmetrics.listen = \"{listen}\"\n"));
    node.wait_for("wait for the cluster state");
    assert_eq!(get(&listen, "/-/healthy").0, 200);
    assert_eq!(get(&listen, "/-/ready"), (503, "it starts\n".to_owned()));
}

#[test]
fn test_metrics_that_nobody_can_ask_for_are_an_error() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("a free port");
    let listen = taken.local_addr().expect("its address");
    let config = format!("id = 1\noxia.address = \"127.0.0.1:1\"\nmetrics.listen = \"{listen}\"\n");
    let mut node = Node::start(&config);
    node.wait_for(&format!("can't listen at {listen} for the metrics"));
    assert_eq!(node.exit().code(), Some(1));
}

#[test]
fn test_a_node_tells_what_is_wrong_with_certificates() {
    let ca = |name: &str| {
        let mut params = CertificateParams::new([name.to_owned()]).expect("a name");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        CertifiedIssuer::self_signed(params, KeyPair::generate().expect("a key")).expect("signs it")
    };
    let (ours, other) = (ca("ours"), ca("other"));
    let section = |signer: &CertifiedIssuer<'_, KeyPair>, year: i32| {
        let key = KeyPair::generate().expect("a key");
        let mut params = CertificateParams::new(["127.0.0.1".to_owned()]).expect("an address");
        params.not_after = date_time_ymd(year, 1, 1);
        let certificate = params.signed_by(&key, signer).expect("signs it").pem();
        let (ca, key) = (ours.pem(), key.serialize_pem());
        format!("[cluster.tls]\nca = '''{ca}'''\ncertificate = '''{certificate}'''\nkey = '''{key}'''\n")
    };
    let (listen, metrics) = (free_address(), free_address());
    let config = format!(
        "id = 10\ndir = \"/missing\"\noxia = {{ address = \"{}\", namespace = \"default\" }}\n\
         metrics.listen = \"{metrics}\"\nserver.listen = \"{listen}\"\n",
        cluster_address()
    );
    let node = Node::start(&(config.clone() + &section(&ours, 2100)));
    node.wait_for("the node runs");
    let ends = "ouroblob_certificate_ends_timestamp_seconds{certificate=\"cluster\"} 4102444800";
    let shows = || get(&metrics, "/metrics").1.lines().any(|line| line == ends);
    assert!(shows());
    for wrong in [section(&other, 2100), section(&ours, 2020)] {
        node.rewrite(&(config.clone() + &wrong));
        node.signal(Signal::HUP);
        let told = node.wait_for("nobody would trust the certificate");
        assert!(told.contains(" ERROR "), "{told}");
        assert!(shows(), "the last one stays");
    }
    let mut plain = TcpStream::connect(&listen).expect("connects");
    plain.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").expect("sends it");
    let refused = node.wait_for("refused a connection");
    assert!(refused.contains(" WARN ") && refused.contains("it doesn't use TLS"), "{refused}");

    drop(node);
    let mut late = Node::start(&(config + &section(&ours, 2020)));
    late.wait_for("nobody would trust the certificate");
    assert!(!late.exit().success());
}
