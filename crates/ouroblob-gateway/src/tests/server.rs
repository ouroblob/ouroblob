use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::time::Duration;

use super::*;
use crate::memory::MemoryStore;

const HEALTHY: &str = "GET /-/healthy HTTP/1.1\r\nHost: a\r\n\r\n";

fn options(threads: usize) -> ServerOptions {
    let mut options = ServerOptions::new(([127, 0, 0, 1], 0).into(), Vec::new());
    options.threads = NonZeroUsize::new(threads);
    options
}

async fn start(options: ServerOptions) -> Server {
    let store = MemoryStore::new();
    Server::start(options, async move || Ok(store.clone())).await.expect("starts")
}

fn connect(server: &Server) -> TcpStream {
    let stream = TcpStream::connect(server.address()).expect("connects");
    stream.set_read_timeout(Some(Duration::from_secs(10))).expect("sets it");
    stream
}

/// Sends a request and reads up to the end of what it expects.
fn ask(stream: &mut TcpStream, request: &str, end: &str) -> String {
    stream.write_all(request.as_bytes()).expect("sends");
    let mut answer = Vec::new();
    while !answer.ends_with(end.as_bytes()) {
        let mut byte = [0];
        stream.read_exact(&mut byte).expect("there is more");
        answer.extend(byte);
    }
    String::from_utf8(answer).expect("text")
}

fn is_closed(mut stream: TcpStream) -> bool {
    // It may be reset too
    !matches!(stream.read(&mut [0]), Ok(1))
}

#[compio::test]
async fn test_anyone_can_ask_if_it_is_healthy() {
    let server = start(options(3)).await;
    let mut stream = connect(&server);
    for _ in 0..2 {
        assert!(ask(&mut stream, HEALTHY, "ok\n").starts_with("HTTP/1.1 200 OK"));
    }
    for _ in 0..20 {
        ask(&mut connect(&server), HEALTHY, "ok\n");
    }
    let address = server.address();
    server.stop().await;
    assert!(TcpStream::connect(address).is_err());
    assert!(is_closed(stream));
}

#[compio::test]
async fn test_too_many_connections_are_closed() {
    let mut options = options(2);
    options.max_connections = 2;
    let server = start(options).await;
    let mut open = [connect(&server), connect(&server)];
    for stream in &mut open {
        ask(stream, HEALTHY, "ok\n");
    }
    assert!(is_closed(connect(&server)));
    drop(open);
    let mut attempts = 0;
    while is_closed(
        connect(&server)
            .try_clone()
            .and_then(|mut stream| {
                stream.write_all(HEALTHY.as_bytes())?;
                Ok(stream)
            })
            .expect("sends"),
    ) {
        attempts += 1;
        assert!(attempts < 100, "the room of closed connections stays taken");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[compio::test]
async fn test_it_does_not_share_the_port_of_another_one() {
    let server = start(options(1)).await;
    let mut options = options(1);
    options.address = server.address();
    let store = async || Ok(MemoryStore::new());
    assert!(matches!(Server::start(options, store).await, Err(Error::Listen { .. })));
}

#[compio::test]
async fn test_a_store_that_cannot_be_opened_is_an_error() {
    let store = async || Err::<MemoryStore, _>(StoreError::Unavailable("no answer".into()));
    let error = Server::start(options(2), store).await.expect_err("it has no store");
    assert_eq!(error.to_string(), "can't open the store: the store is busy or away: no answer");
}

#[compio::test]
async fn test_a_request_that_runs_may_end_when_it_stops() {
    let server = start(options(1)).await;
    let mut stream = connect(&server);
    // The server waits for the end of the headers, or of the body once it answers
    let request = "PUT /bucket/a HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\n12";
    stream.write_all(request.as_bytes()).expect("sends");
    std::thread::sleep(Duration::from_millis(100));
    let client = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        stream.write_all(b"34").expect("it is still open");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("it is closed at the end");
        answer
    });
    server.stop().await;
    let answer = client.join().expect("it hears an answer");
    assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
}

#[compio::test]
async fn test_a_client_that_asks_first_sends_no_body_in_vain() {
    let server = start(options(1)).await;
    let request = "PUT /bucket/a HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n";
    let answer = ask(&mut connect(&server), request, "</Error>");
    assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
}
