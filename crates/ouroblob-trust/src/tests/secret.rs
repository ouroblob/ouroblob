use std::iter::repeat_n;
use std::rc::Rc;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use grpc_compio::client::GrpcService;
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
        let request = match call.requests.single().await {
            Ok(request) => request,
            Err(status) => return status,
        };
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
            let guard = guard.guard(NODE);
            let server = Server::builder().listen(listen).interceptor(guard.clone()).add_service(guard);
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
    for shelf in 1..=4 {
        assert_eq!(code(list(strict.clone(), shelf).await), Code::Unauthenticated, "{shelf}");
    }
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
    let new = channel.clone().interceptor(trust(secret('b'), None).caller(NODE));
    let again = channel;
    // The node has the old one
    assert_eq!(list(old.clone(), 1).await.expect("the same"), 1);
    assert_eq!(list(both.clone(), 1).await.expect("one is the same"), 1);
    assert_eq!(code(list(new.clone(), 1).await), Code::Unauthenticated);
    // It has both
    changing.set_secrets(Secrets { secret: secret('b'), old_secret: secret('a'), insecure: false });
    for channel in [&old, &both, &new] {
        assert_eq!(list(channel.clone(), 2).await.expect("one is the same"), 0);
    }
    // It has only the new one. Whoever has both asks again from time to time, as here a new one
    let both = again.interceptor(trust(secret('b'), secret('a')).caller(NODE));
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
async fn test_a_call_counts_only_for_some_minutes() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let start = start_of(&channel).await;
    let at = |time: u64| with_proof(&channel, said(start, time, Uuid::new_v4()));
    let now = now_ms();
    // A clock can be wrong, also right after the node has started
    for time in [now, now + 60_000, now - 60_000] {
        // It counts, but the message has no proof
        let refused = list(at(time), 1).await.expect_err("it has no proof");
        assert_eq!(refused.message(), "a message was changed on its way");
    }
    for time in [0, now - 600_000, now + 600_000, u64::MAX] {
        let refused = list(at(time), 1).await.expect_err("too far away");
        assert!(refused.message().contains("seconds apart"), "{refused}");
    }
}

#[test]
fn test_secrets_are_not_shown() {
    let trust = trust(secret('q'), secret('z'));
    let shown = format!("{trust:?}");
    assert!(!shown.contains("qq") && !shown.contains("zz"), "{shown}");
}

/// Has a call say this about itself, whatever it is.
fn with_proof(channel: &Channel, values: [String; 4]) -> Channel {
    channel.clone().interceptor(async move |_: &str, request: &mut Request<()>| {
        for (name, value) in [START, TIME, NONCE, PROOF].into_iter().zip(&values) {
            // Some can't be sent at all
            if let Ok(value) = value.parse() {
                request.metadata_mut().insert(name, value);
            }
        }
        Ok(())
    })
}

/// Returns what the node says since when it runs.
async fn start_of(channel: &Channel) -> Uuid {
    let trust = trust(secret('a'), None);
    list(channel.clone().interceptor(trust.caller(NODE)), 2).await.expect("it answers");
    trust.starts()[&NODE].id
}

/// Returns what a call says that was made then: the start of the node that it is for, the time,
/// the nonce and the proof.
fn said(start: Uuid, time: u64, nonce: Uuid) -> [String; 4] {
    let secret = secret('a').expect("there is one");
    let mac = call_mac(&secret, "/ouroblob.replica.v1.Replica/VolumeList", NODE, start, time, nonce);
    [start.to_string(), time.to_string(), nonce.to_string(), encode(mac)]
}

#[compio::test]
async fn test_no_call_is_trusted_that_was_changed() {
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let start = start_of(&channel).await;
    let mut trusted = 0;
    run(4 << 20, async |random: &mut Random| {
        let (time, nonce) = (now_ms(), Uuid::new_v4());
        let mut values = said(start, time, nonce);
        for value in &mut values {
            if random.once_in(2) {
                let number = random.number().to_string();
                *value = random.damage_text(value, &[",", ",,", "=", "+", "-", " ", "{", "0", &number]);
            }
        }
        let refused =
            list(with_proof(&channel, values.clone()), 2).await.expect_err("the message has no proof");
        if refused.message() == "a message was changed on its way" {
            // The same can be written in other ways, but it has to be the same
            let [said_start, said_time, said_nonce, proof] = &values;
            assert_eq!(said_start.trim().parse(), Ok(start), "{values:?}");
            assert_eq!(said_time.trim().parse(), Ok(time), "{values:?}");
            assert_eq!(said_nonce.trim().parse(), Ok(nonce), "{values:?}");
            assert!(proof.contains(&said(start, time, nonce)[3]), "{values:?}");
            trusted += 1;
            let again = list(with_proof(&channel, values), 2).await.expect_err("it is the same");
            assert_eq!(again.message(), "the call was made before");
        }
    })
    .await;
    assert!(trusted > 0);
}

/// Passes calls on to a node, and changes something on the way, as somebody between two
/// machines can.
struct Between {
    node: Channel,
    change: Change,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Nothing,
    Request,
    Response,
    /// The answer ends before its message.
    End,
    /// It says that all is well, or that something is gone.
    Code(Code),
}

impl Service for Between {
    async fn call(&self, mut call: Call) -> Status {
        let path = call.path().to_owned();
        let is_hello = path == HELLO;
        let mut request = Request::new(());
        for name in [START, TIME, NONCE, PROOF] {
            if let Some(value) = text(&call, name) {
                put(request.metadata_mut(), name, value.to_owned());
            }
        }
        let stream = self.node.call(&path, request, 1 << 20).await.expect("it is there");
        while let Ok(Some(message)) = call.requests.message().await {
            let mut message = message.to_vec();
            if self.change == Change::Request {
                // Another shelf
                message[1] = 3;
            }
            _ = stream.send_message(message.into()).await;
        }
        stream.close_send();
        let mut status = loop {
            match stream.message().await {
                Ok(Some(_)) if self.change == Change::End => {}
                Ok(Some(message)) => {
                    let mut message = message.to_vec();
                    if self.change == Change::Response {
                        message[0] ^= 1;
                    }
                    _ = call.responses.send_message(message.into()).await;
                }
                Ok(None) => {
                    let mut status = Status::ok("");
                    *status.metadata_mut() = stream.trailers().unwrap_or_default();
                    break status;
                }
                Err(status) => break status,
            }
        };
        if let Change::Code(code) = self.change
            && !is_hello
        {
            let metadata = status.metadata().clone();
            status = Status::new(code, "");
            *status.metadata_mut() = metadata;
        }
        status
    }
}

#[compio::test]
async fn test_nobody_on_the_way_can_change_anything() {
    let (slots, _) = node(trust(secret('a'), None)).await;
    let address = slots.local_addrs()[0];
    let behind = async |change, shelf| {
        let slots = Slots::new("between", 1)
            .add_server(move |_| {
                let node = Endpoint::from_shared(format!("http://{address}")).expect("an address");
                let node = node.proxy(None).connect_lazy();
                let listen = "127.0.0.1:0".parse().expect("an address");
                Server::builder()
                    .listen(listen)
                    .add_service_named("ouroblob.replica.v1.Replica", Between { node: node.clone(), change })
                    .add_service_named(TRUST, Between { node, change })
            })
            .serve();
        slots.ready().await.expect("starts");
        let between =
            Endpoint::from_shared(format!("http://{}", slots.local_addrs()[0])).expect("an address");
        let between = between.proxy(None).connect_lazy().interceptor(trust(secret('a'), None).caller(NODE));
        list(between, shelf).await
    };
    assert_eq!(behind(Change::Nothing, 1).await.expect("nothing was changed"), 1);
    assert_eq!(code(behind(Change::Nothing, 3).await), Code::NotFound);
    for change in [Change::Request, Change::Response, Change::End, Change::Code(Code::NotFound)] {
        assert_eq!(code(behind(change, 1).await), Code::Unauthenticated, "{change:?}");
    }
    // A volume that can't be read must not look as if all were well, or as if it were gone
    for change in [Change::Code(Code::Ok), Change::Code(Code::DataLoss)] {
        assert_eq!(code(behind(change, 3).await), Code::Unauthenticated, "{change:?}");
    }
}

#[compio::test]
async fn test_a_call_never_counts_again_after_a_restart() {
    // The clock of the caller goes ahead a bit, which is allowed
    let (_node, channel) = node(trust(secret('a'), None)).await;
    let heard = said(start_of(&channel).await, now_ms() + 60_000, Uuid::new_v4());
    let message = async |channel: &Channel| {
        let refused =
            list(with_proof(channel, heard.clone()), 1).await.expect_err("the message has no proof");
        refused.message().to_owned()
    };
    assert_eq!(message(&channel).await, "a message was changed on its way", "the call itself counts");
    assert_eq!(message(&channel).await, "the call was made before");
    // The same node after a restart
    let (_node, channel) = node(trust(secret('a'), None)).await;
    assert_eq!(message(&channel).await, "the node has started again since the caller has asked");
}

#[compio::test]
async fn test_a_caller_soon_knows_that_a_node_has_started_again() {
    let trust = trust(secret('a'), None);
    let (_node, channel) = node(trust.clone()).await;
    assert_eq!(list(channel.interceptor(trust.caller(NODE)), 1).await.expect("it answers"), 1);
    // The same node after a restart. The clock of the caller doesn't matter
    let (_node, channel) = node(trust.clone()).await;
    let channel = channel.interceptor(trust.caller(NODE));
    assert_eq!(code(list(channel.clone(), 1).await), Code::Unavailable);
    assert_eq!(list(channel, 1).await.expect("it knows it now"), 1);
}
