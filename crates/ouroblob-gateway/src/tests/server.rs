use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::time::Duration;

use futures_rustls::TlsConnector;
use futures_rustls::rustls::ClientConfig;
use futures_rustls::rustls::RootCertStore;
use futures_util::AsyncReadExt;
use futures_util::AsyncWriteExt;
use rcgen::CertificateParams;
use rcgen::KeyPair;
use rcgen::date_time_ymd;

use super::*;
use crate::client::Client;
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

fn certificate(until: i32) -> ServerCertificate {
    let mut params = CertificateParams::new(["s3.test".to_owned()]).expect("a name");
    params.not_after = date_time_ymd(until, 1, 1);
    let key = KeyPair::generate().expect("a key");
    let certificate = params.self_signed(&key).expect("signs it").pem();
    ServerCertificate { certificate: certificate.into(), key: key.serialize_pem().into() }
}

/// Asks over TLS whether the server is healthy, and trusts only that certificate.
async fn ask_encrypted(server: &Server, trusted: &ServerCertificate) -> io::Result<String> {
    let mut roots = RootCertStore::empty();
    let trusted = CertificateDer::from_pem_slice(&trusted.certificate).expect("it is one");
    roots.add(trusted).expect("it is one");
    #[allow(deprecated, reason = "as in the server")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
    let config = config.expect("they fit").with_root_certificates(roots).with_no_client_auth();
    let stream = Box::pin(AsyncStream::new(compio::net::TcpStream::connect(server.address()).await?));
    let name = "s3.test".try_into().expect("a name");
    let mut stream = TlsConnector::from(Arc::new(config)).connect(name, stream).await?;
    let request = HEALTHY.replace("Host: a", "Host: a\r\nConnection: close");
    stream.write_all(request.as_bytes()).await?;
    stream.flush().await?;
    let mut answer = String::new();
    // The server says that it is the end: otherwise this fails
    stream.read_to_string(&mut answer).await?;
    Ok(answer)
}

#[compio::test]
async fn test_with_a_certificate_connections_are_encrypted() {
    let (first, second) = (certificate(4000), certificate(4000));
    let mut options = options(2);
    options.certificate = Some(first.clone());
    let server = start(options).await;
    let answer = ask_encrypted(&server, &first).await.expect("it trusts it");
    assert!(answer.starts_with("HTTP/1.1 200 OK") && answer.ends_with("ok\n"), "{answer}");
    ask_encrypted(&server, &second).await.expect_err("it is another one");

    // Whoever doesn't know that gets no answer, and holds nobody up
    let mut plain = connect(&server);
    plain.write_all(HEALTHY.as_bytes()).expect("sends");
    let mut answer = Vec::new();
    let _ = plain.read_to_end(&mut answer);
    assert!(!answer.starts_with(b"HTTP"));
    let _silent = connect(&server);

    // A new certificate
    let mixed = ServerCertificate { key: first.key.clone(), ..second.clone() };
    assert!(matches!(server.set_certificate(&mixed), Err(Error::Certificate(_))));
    ask_encrypted(&server, &first).await.expect("the first one stays");
    let old = server.set_certificate(&certificate(2020)).expect_err("it has expired").to_string();
    assert!(old.contains("has expired"), "{old}");
    ask_encrypted(&server, &first).await.expect("the first one stays");
    server.set_certificate(&second).expect("they belong together");
    let until = server.validity().expect("there is one").end;
    assert!(until > SystemTime::now() + Duration::from_secs(1 << 32));
    ask_encrypted(&server, &second).await.expect("it trusts it");
    ask_encrypted(&server, &first).await.expect_err("it is another one now");
    server.stop().await;
}

#[compio::test]
async fn test_a_wrong_certificate_is_an_error() {
    for (certificate, key) in
        [(&b""[..], &b""[..]), (&certificate(4000).certificate, b"a"), (b"a", &certificate(4000).key)]
    {
        let mut options = options(1);
        options.certificate = Some(ServerCertificate { certificate: certificate.into(), key: key.into() });
        let error = Server::start(options, async || Ok(MemoryStore::new())).await.expect_err("it is wrong");
        assert!(matches!(error, Error::Certificate(_)), "{error}");
    }
}

#[compio::test]
async fn test_keys_can_change_while_it_runs() {
    let client = Client::start().await;
    assert_eq!(client.send("GET", "/", &[], "").status, 200);
    client.server.set_keys(vec![AccessKey::new("other", "secret")]);
    assert_eq!(client.send("GET", "/", &[], "").error(), (403, "InvalidAccessKeyId"));
    client.server.set_keys(vec![AccessKey::new("key", "wrong")]);
    assert_eq!(client.send("GET", "/", &[], "").error(), (403, "SignatureDoesNotMatch"));
    client.server.set_keys(vec![AccessKey::new("key", "secret")]);
    assert_eq!(client.send("GET", "/", &[], "").status, 200);
}

#[compio::test]
async fn test_no_connection_lives_forever() {
    let server = start(options(1)).await;
    let (mut idle, mut busy) = (connect(&server), connect(&server));
    ask(&mut idle, HEALTHY, "ok\n");
    // One whose request takes longer
    busy.write_all(b"PUT /bucket/a HTTP/1.1\r\nHost: a\r\nContent-Length: 4\r\n\r\n12").expect("sends");
    std::thread::sleep(MAX_AGE + Duration::from_millis(500));
    assert!(is_closed(idle));
    busy.write_all(b"34").expect("it is still open");
    let mut answer = String::new();
    busy.read_to_string(&mut answer).expect("it is closed after that");
    assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
    ask(&mut connect(&server), HEALTHY, "ok\n");
}
