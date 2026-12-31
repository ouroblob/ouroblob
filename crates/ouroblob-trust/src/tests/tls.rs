use std::iter::repeat_n;
use std::net::SocketAddr;

use grpc_compio::Code;
use grpc_compio::Status;
use grpc_compio::client::Endpoint;
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::server::Service;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_types::NodeId;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::ExtendedKeyUsagePurpose;
use rcgen::IsCa;
use rcgen::KeyPair;
use rcgen::date_time_ymd;

use super::*;
use crate::Secrets;

const NODE: NodeId = NodeId::new(7);

type Ca = CertifiedIssuer<'static, KeyPair>;

fn ca() -> Ca {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(params, KeyPair::generate().expect("a key")).expect("signs it")
}

/// Makes a certificate for `name` that `signer` signs, of a part that trusts `trusted`.
fn certificates(signer: &Ca, trusted: &Ca, name: &str) -> Certificates {
    certificates_until(signer, trusted, name, 4000)
}

/// Like [`certificates`], but only until the start of that year.
fn certificates_until(signer: &Ca, trusted: &Ca, name: &str, year: i32) -> Certificates {
    certificates_with(signer, trusted, name, |params| params.not_after = date_time_ymd(year, 1, 1))
}

fn certificates_with(
    signer: &Ca,
    trusted: &Ca,
    name: &str,
    change: impl FnOnce(&mut CertificateParams),
) -> Certificates {
    let key = KeyPair::generate().expect("a key");
    let mut params = CertificateParams::new([name.to_owned()]).expect("a name");
    change(&mut params);
    let certificate = params.signed_by(&key, signer).expect("signs it");
    Certificates {
        ca: trusted.pem().into(),
        certificate: certificate.pem().into(),
        key: key.serialize_pem().into(),
    }
}

/// Trusts those with this certificate and the secret of the tests.
fn trust(certificates: Certificates) -> Trust {
    let secret = Some(repeat_n('a', 32).collect());
    // Also those that nobody else trusts
    let trust = Trust::new(Secrets { secret, ..Secrets::default() });
    trust.with_unchecked(certificates, TlsStep::Only).expect("they can be read")
}

/// Answers without a message.
struct Nothing;

impl Service for Nothing {
    async fn call(&self, _: Call) -> Status {
        Status::ok("")
    }
}

async fn node(trust: Trust) -> (SlotsHandle<()>, SocketAddr) {
    let slots = Slots::new("node", 1)
        .add_server(move |_| {
            let listen = "127.0.0.1:0".parse().expect("an address");
            let server = trust.secure(Server::builder().listen(listen)).expect("they are right");
            let guard = trust.guard(NODE);
            let server = server.interceptor(guard.clone()).add_service(guard);
            server.add_service_named("ouroblob.replica.v1.Replica", Nothing)
        })
        .serve();
    slots.ready().await.expect("starts");
    let address = slots.local_addrs()[0];
    (slots, address)
}

/// Calls the node over a new connection.
async fn call(trust: &Trust, endpoint: Endpoint) -> Result<(), Status> {
    let client = ReplicaClient::new(endpoint.connect_lazy().interceptor(trust.caller(NODE)));
    let mut answer = client.volume_list(VolumeListRequest::default()).await?.into_inner();
    assert_eq!(answer.message().await?, None);
    Ok(())
}

#[compio::test]
async fn test_both_sides_need_a_certificate_of_the_cluster() {
    let (ours, other) = (ca(), ca());
    let (_node, address) = node(trust(certificates(&ours, &ours, "127.0.0.1"))).await;
    let address = address.to_string();

    let good = trust(certificates(&ours, &ours, "gateway"));
    call(&good, good.endpoint(&address).expect("an address")).await.expect("all is right");
    // The names of nodes count
    let port = address.rsplit_once(':').expect("it has a port").1;
    let by_name = good.endpoint(&format!("localhost:{port}")).expect("an address");
    call(&good, by_name).await.expect_err("the certificate has another name");

    // The node doesn't know the CA of the caller, or the caller that of the node
    for wrong in [certificates(&other, &ours, "gateway"), certificates(&ours, &other, "gateway")] {
        let wrong = trust(wrong);
        call(&wrong, wrong.endpoint(&address).expect("an address")).await.expect_err("they are strangers");
    }
    // Without TLS
    let plain = Endpoint::from_shared(format!("http://{address}")).expect("an address").proxy(None);
    let error = call(&good, plain).await.expect_err("it isn't encrypted");
    assert_eq!(error.code(), Code::Unavailable, "{error}");
}

#[compio::test]
async fn test_new_certificates_count_at_once() {
    let (old, new) = (ca(), ca());
    let ours = trust(certificates(&old, &old, "127.0.0.1"));
    let (_node, address) = node(ours.clone()).await;
    let caller = trust(certificates(&new, &new, "gateway"));
    let endpoint = || caller.endpoint(&address.to_string()).expect("an address");
    call(&caller, endpoint()).await.expect_err("they are strangers");

    // A key that belongs to another certificate changes nothing
    let mixed = Certificates { key: certificates(&new, &new, "a").key, ..certificates(&new, &new, "a") };
    let _ = ours.set_certificates(mixed).expect_err("they don't belong together");
    call(&caller, endpoint()).await.expect_err("they are still strangers");

    ours.set_certificates(certificates(&new, &new, "127.0.0.1")).expect("they are right");
    call(&caller, endpoint()).await.expect("they know each other now");
}

#[compio::test]
async fn test_certificates_that_have_expired_are_of_no_use() {
    let ca = ca();
    let good = || trust(certificates(&ca, &ca, "127.0.0.1"));
    let expired = || trust(certificates_until(&ca, &ca, "127.0.0.1", 2020));
    for (is_right, node_has, caller) in
        [(true, good(), good()), (false, expired(), good()), (false, good(), expired())]
    {
        let (_node, address) = node(node_has).await;
        let endpoint = caller.endpoint(&address.to_string()).expect("an address");
        assert_eq!(call(&caller, endpoint).await.is_ok(), is_right);
    }
}

#[compio::test]
async fn test_a_cluster_gets_tls_step_by_step() {
    let (ours, other) = (ca(), ca());
    let secrets = || Secrets { secret: Some(repeat_n('a', 32).collect()), ..Secrets::default() };
    let step = |ca: &Ca, step| {
        let certificates = certificates(ca, ca, "127.0.0.1");
        Trust::new(secrets()).with_tls_step(certificates, step).expect("they are right")
    };
    let steps = || {
        [
            ("none", Trust::new(secrets())),
            ("accept both", step(&ours, TlsStep::AcceptBoth)),
            ("use", step(&ours, TlsStep::Use)),
            ("only", step(&ours, TlsStep::Only)),
        ]
    };
    for (at, (name, node_has)) in steps().into_iter().enumerate() {
        let (_node, address) = node(node_has).await;
        let call = async |caller: &Trust| {
            let endpoint = caller.endpoint(&address.to_string()).expect("an address");
            call(caller, endpoint).await
        };
        for (caller_at, (caller_name, caller)) in steps().iter().enumerate() {
            // Those of the same step and the next one get along, also in the other direction
            let uses_tls = caller_at >= 2;
            let fits = if uses_tls { at >= 1 } else { at <= 2 };
            let called = call(caller).await;
            assert_eq!(called.is_ok(), fits, "{caller_name} calls {name}: {called:?}");
            assert!(fits || at.abs_diff(caller_at) > 1);
        }
        call(&step(&other, TlsStep::Use)).await.expect_err("it has a certificate of another CA");
    }
}

#[compio::test]
async fn test_new_certificates_count_at_once_on_the_way_to_tls() {
    let (old, new) = (ca(), ca());
    let of = |ca: &Ca| certificates(ca, ca, "127.0.0.1");
    let ours = Trust::new(Secrets::default()).with_tls_step(of(&old), TlsStep::Use).expect("they are right");
    let (_node, address) = node(ours.clone()).await;
    let caller = Trust::new(Secrets::default()).with_tls(of(&new)).expect("they are right");
    let endpoint = || caller.endpoint(&address.to_string()).expect("an address");
    call(&caller, endpoint()).await.expect_err("they are strangers");
    ours.set_certificates(of(&new)).expect("they are right");
    let error = call(&caller, endpoint()).await.expect_err("it has no secret").code();
    assert_eq!(error, Code::Unauthenticated, "it is let in, but neither has a secret");
}

#[compio::test]
async fn test_a_certificate_that_nobody_would_trust_is_not_taken() {
    let (old, new) = (ca(), ca());
    let good = certificates(&old, &old, "127.0.0.1");
    let ours = trust(good.clone());
    let (_node, address) = node(ours.clone()).await;
    let caller = trust(certificates(&old, &old, "gateway"));
    let only = |purpose: ExtendedKeyUsagePurpose| {
        certificates_with(&old, &old, "a", |params| params.extended_key_usages = vec![purpose])
    };
    for (what, wrong) in [
        ("of another CA", certificates(&new, &old, "127.0.0.1")),
        ("expired", certificates_until(&old, &old, "127.0.0.1", 2020)),
        (
            "not valid yet",
            certificates_with(&old, &old, "a", |params| params.not_before = date_time_ymd(3000, 1, 1)),
        ),
        ("only for servers", only(ExtendedKeyUsagePurpose::ServerAuth)),
        ("only for clients", only(ExtendedKeyUsagePurpose::ClientAuth)),
    ] {
        let error = ours.set_certificates(wrong.clone()).expect_err(what).to_string();
        assert!(error.contains("nobody would trust the certificate"), "{what}: {error}");
        _ = Trust::new(Secrets::default()).with_tls(wrong).expect_err(what);
        let endpoint = caller.endpoint(&address.to_string()).expect("an address");
        call(&caller, endpoint).await.expect("the last one stays");
    }
}

#[test]
fn test_when_a_certificate_counts() {
    let ca = ca();
    let of = |from: i32, until: i32| {
        certificates_with(&ca, &ca, "a", |params| {
            (params.not_before, params.not_after) = (date_time_ymd(from, 1, 1), date_time_ymd(until, 1, 1));
        })
    };
    let ours = Trust::new(Secrets::default()).with_tls(of(2020, 2100)).expect("they are right");
    let seconds = |time: SystemTime| time.duration_since(UNIX_EPOCH).expect("after 1970").as_secs();
    let validity = || ours.validity().expect("there is one");
    assert_eq!((seconds(validity().start), seconds(validity().end)), (1_577_836_800, 4_102_444_800));
    ours.set_certificates(of(2020, 2099)).expect("they are right");
    assert_eq!(seconds(validity().end), 4_070_908_800);
    assert_eq!(Trust::new(Secrets::default()).validity(), None);
}
