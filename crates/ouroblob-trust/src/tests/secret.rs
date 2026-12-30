use std::iter::repeat_n;
use std::rc::Rc;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use grpc_compio::server::Server;
use grpc_compio::server::Service;
use grpc_compio::server::Slots;
use grpc_compio::server::SlotsHandle;
use ouroblob_proto::replica::VolumeListRequest;
use ouroblob_proto::replica::replica_client::ReplicaClient;
use ouroblob_test_random::Random;
use ouroblob_test_random::run;

use super::*;

const NODE: NodeId = NodeId::new(7);

/// A secret, of which there are as many as there are letters.
fn secret(letter: char) -> Option<String> {
    Some(repeat_n(letter, MIN_SECRET).collect())
}

/// Trusts those with one of these secrets.
fn trust(new: Option<String>, old: Option<String>) -> Trust {
    Trust::new(Secrets { secret: new, old_secret: old, insecure: false })
}

/// Trusts everybody.
fn insecure(secret: Option<String>) -> Trust {
    Trust::new(Secrets { secret, old_secret: None, insecure: true })
}

/// Answers with one message, or with none, or that nothing is there, or that somebody is ill.
struct Lists;

impl Service for Lists {
    async fn call(&self, mut call: Call) -> Status {
        let request = call.requests.single().await.expect("it comes");
        match request.last() {
            Some(1) => {
                call.responses.send_message(Bytes::new()).await.err().unwrap_or_else(|| Status::ok(""))
            }
            Some(2) => Status::ok(""),
            Some(3) => Status::not_found("it is gone"),
            _ => Status::unavailable("try again"),
        }
    }
}

/// Starts a node. It stops when the first value is dropped.
async fn node(guard: Trust) -> (SlotsHandle<()>, Channel) {
    let slots = Slots::new("node", 1)
        .add_server(move |_| {
            let listen = "127.0.0.1:0".parse().expect("an address");
            let mut server = Server::builder().listen(listen).interceptor(guard.guard(NODE));
            server.add_service_named("ouroblob.replica.v1.Replica", Lists)
        })
        .serve();
    slots.ready().await.expect("starts");
    let address = slots.local_addrs()[0];
    let endpoint = Endpoint::from_shared(format!("http://{address}")).expect("an address");
    (slots, endpoint.proxy(None).connect_lazy())
}

/// Calls the node, and returns how many messages it answers with.
async fn list(channel: Channel, shelf: u64) -> Result<usize, Status> {
    let mut list = ReplicaClient::new(channel).volume_list(VolumeListRequest { shelf }).await?.into_inner();
    let mut count = 0;
    while list.message().await?.is_some() {
        count += 1;
    }
    Ok(count)
}

fn code(result: Result<usize, Status>) -> Code {
    result.expect_err("it fails").code()
}

#[compio::test]
async fn test_those_with_the_same_secret_trust_each_other() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let channel = channel.interceptor(trust(secret('a'), None).caller(NODE));
    assert_eq!(list(channel.clone(), 1).await.expect("it answers"), 1);
    assert_eq!(list(channel.clone(), 2).await.expect("it answers"), 0);
    // Errors are those of the node
    assert_eq!(code(list(channel.clone(), 3).await), Code::NotFound);
    assert_eq!(code(list(channel, 4).await), Code::Unavailable);
}

#[compio::test]
async fn test_a_node_refuses_those_who_do_not_know_its_secret() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    assert_eq!(code(list(channel.clone(), 1).await), Code::Unauthenticated);
    for caller in [trust(None, None), trust(secret('b'), None), insecure(secret('b'))] {
        let channel = channel.clone().interceptor(caller.caller(NODE));
        assert_eq!(code(list(channel, 1).await), Code::Unauthenticated);
    }
    // What is meant for another node
    let channel = channel.interceptor(trust(secret('a'), None).caller(NodeId::new(8)));
    assert_eq!(code(list(channel, 1).await), Code::Unauthenticated);
}

#[compio::test]
async fn test_without_a_secret_a_node_refuses_everybody() {
    let (_node, channel) = node(Trust::default()).await;
    assert_eq!(code(list(channel.clone(), 1).await), Code::Unauthenticated);
    let channel = channel.interceptor(trust(secret('a'), None).caller(NODE));
    assert_eq!(code(list(channel, 1).await), Code::Unauthenticated);
}

#[compio::test]
async fn test_a_node_that_does_not_know_the_secret_is_not_believed() {
    let (_node, channel) = node(insecure(None)).await;
    assert_eq!(list(channel.clone(), 1).await.expect("it trusts everybody"), 1);
    let caller = trust(secret('a'), None).caller(NODE);
    let strict = channel.clone().interceptor(caller);
    for shelf in 1..=3 {
        assert_eq!(code(list(strict.clone(), shelf).await), Code::Unauthenticated, "{shelf}");
    }
    // It only has the caller ask again
    assert_eq!(code(list(strict, 4).await), Code::Unavailable);
    // Unless the caller trusts everybody, too
    let channel = channel.interceptor(insecure(secret('a')).caller(NODE));
    assert_eq!(list(channel.clone(), 1).await.expect("it is believed"), 1);
    assert_eq!(code(list(channel, 3).await), Code::NotFound);
}

#[compio::test]
async fn test_a_secret_is_replaced_while_some_have_the_old_one() {
    let changing = trust(secret('a'), None);
    let (_node, channel) = node(changing.clone()).await;
    let old = channel.clone().interceptor(trust(secret('a'), None).caller(NODE));
    let both = channel.clone().interceptor(trust(secret('b'), secret('a')).caller(NODE));
    let new = channel.interceptor(trust(secret('b'), None).caller(NODE));
    // The node has the old one
    assert_eq!(list(old.clone(), 1).await.expect("the same"), 1);
    assert_eq!(list(both.clone(), 1).await.expect("one is the same"), 1);
    assert_eq!(code(list(new.clone(), 1).await), Code::Unauthenticated);
    // It has both
    changing.set_secrets(Secrets { secret: secret('b'), old_secret: secret('a'), insecure: false });
    for channel in [&old, &both, &new] {
        assert_eq!(list(channel.clone(), 2).await.expect("one is the same"), 0);
    }
    // It has only the new one
    changing.set_secrets(Secrets { secret: secret('b'), old_secret: None, insecure: false });
    assert_eq!(code(list(old, 1).await), Code::Unauthenticated);
    assert_eq!(list(both, 1).await.expect("one is the same"), 1);
    assert_eq!(list(new, 1).await.expect("the same"), 1);
}

#[compio::test]
async fn test_a_call_that_somebody_has_heard_is_of_no_use() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let heard = Rc::new(RefCell::new(None));
    let hear = heard.clone();
    let caller = channel.clone().interceptor(trust(secret('a'), None).caller(NODE)).interceptor(
        async move |_: &str, request: &mut Request<()>| {
            hear.replace(Some(request.metadata().clone()));
            Ok(())
        },
    );
    assert_eq!(list(caller, 1).await.expect("it answers"), 1);
    let heard = heard.take().expect("there was a call");
    let again = |metadata: MetadataMap| {
        channel.clone().interceptor(async move |_: &str, request: &mut Request<()>| {
            *request.metadata_mut() = metadata.clone();
            Ok(())
        })
    };
    let refused = list(again(heard.clone()), 1).await.expect_err("it is the same");
    assert_eq!(refused.message(), "the call was made before");
    // The proof doesn't fit anything else
    let mut other = heard.clone();
    other.insert(NONCE, Uuid::new_v4().to_string().parse().expect("ASCII"));
    let refused = list(again(other), 1).await.expect_err("it isn't signed");
    assert_eq!(refused.message(), "the caller has another secret, or means another node");
    let client = ReplicaClient::new(again(heard));
    let refused = client.volume_delete(ouroblob_proto::replica::VolumeDeleteRequest::default()).await;
    let refused = refused.expect_err("another method");
    assert_eq!(refused.message(), "the caller has another secret, or means another node");
}

#[compio::test]
async fn test_a_call_counts_only_for_some_minutes_and_not_after_a_restart() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let at = |time: u64| {
        let (secret, nonce) = (secret('a').expect("there is one"), Uuid::new_v4());
        let mac = call_mac(&secret, "/ouroblob.replica.v1.Replica/VolumeList", NODE, time, nonce);
        let values = [(TIME, time.to_string()), (NONCE, nonce.to_string()), (PROOF, encode(mac))];
        channel.clone().interceptor(async move |_: &str, request: &mut Request<()>| {
            for (name, value) in &values {
                request.metadata_mut().insert(*name, value.parse().expect("ASCII"));
            }
            Ok(())
        })
    };
    let now = now_ms();
    assert_eq!(list(at(now), 1).await.expect("it is from now"), 1);
    assert_eq!(list(at(now + 60_000), 1).await.expect("a clock can be wrong"), 1);
    for time in [0, now - 600_000, now + 600_000, u64::MAX] {
        let refused = list(at(time), 1).await.expect_err("too far away");
        assert!(refused.message().contains("seconds apart"), "{refused}");
    }
    let refused = list(at(now - 60_000), 1).await.expect_err("nobody knows whether it is new");
    assert_eq!(refused.code(), Code::Unavailable);
}

#[test]
fn test_secrets_are_not_shown() {
    let trust = trust(secret('q'), secret('z'));
    let shown = format!("{trust:?}");
    assert!(!shown.contains("qq") && !shown.contains("zz"), "{shown}");
}

/// Has a call say this about itself, whatever it is.
fn with_proof(channel: &Channel, values: [String; 3]) -> Channel {
    channel.clone().interceptor(async move |_: &str, request: &mut Request<()>| {
        for (name, value) in [TIME, NONCE, PROOF].into_iter().zip(&values) {
            // Some can't be sent at all
            if let Ok(value) = value.parse() {
                request.metadata_mut().insert(name, value);
            }
        }
        Ok(())
    })
}

/// Returns what a call says that was made then: the time, the nonce and the proof.
fn said(time: u64, nonce: Uuid) -> [String; 3] {
    let secret = secret('a').expect("there is one");
    let mac = call_mac(&secret, "/ouroblob.replica.v1.Replica/VolumeList", NODE, time, nonce);
    [time.to_string(), nonce.to_string(), encode(mac)]
}

#[compio::test]
async fn test_no_call_is_trusted_that_was_changed() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let mut trusted = 0;
    run(4 << 20, async |random: &mut Random| {
        let (time, nonce) = (now_ms(), Uuid::new_v4());
        let mut values = said(time, nonce);
        for value in &mut values {
            if random.once_in(2) {
                let number = random.number().to_string();
                *value = random.damage_text(value, &[",", ",,", "=", "+", "-", " ", "{", "0", &number]);
            }
        }
        if list(with_proof(&channel, values.clone()), 2).await.is_ok() {
            // The same can be written in other ways, but it has to be the same
            let [said_time, said_nonce, proof] = &values;
            assert_eq!(said_time.trim().parse(), Ok(time), "{values:?}");
            assert_eq!(said_nonce.trim().parse(), Ok(nonce), "{values:?}");
            assert!(proof.contains(&said(time, nonce)[2]), "{values:?}");
            trusted += 1;
            list(with_proof(&channel, values), 2).await.expect_err("it was made before");
        }
    })
    .await;
    assert!(trusted > 0);
}
