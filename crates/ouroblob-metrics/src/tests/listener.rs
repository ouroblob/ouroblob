use std::cell::Cell;

use super::*;

/// Sends a request, and returns all that is answered.
async fn ask(address: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).await.expect("connects");
    stream.write_all(request.to_owned()).await.0.expect("sends it");
    let BufResult(read, answer) = stream.read_to_end(Vec::new()).await;
    read.expect("reads it");
    String::from_utf8(answer).expect("is text")
}

async fn with_listener(ready: &Cell<bool>, test: impl AsyncFnOnce(SocketAddr)) {
    let listener = Listener::bind("127.0.0.1:0".parse().expect("an address")).await.expect("listens");
    let page = || {
        let mut page = Page::default();
        page.counter("a_total", "All.", [("", 1)]);
        page
    };
    let is_ready = || if ready.get() { Ok(()) } else { Err("it only starts".to_owned()) };
    let serve = std::pin::pin!(listener.serve(page, is_ready));
    let test = std::pin::pin!(test(listener.address().expect("it has one")));
    assert!(matches!(select(serve, test).await, Either::Right(_)), "it ended");
}

#[compio::test]
async fn test_it_tells_what_is_asked() {
    let ready = Cell::new(false);
    with_listener(&ready, async |address| {
        let get = async |path: &str| ask(address, &format!("GET {path} HTTP/1.1\r\nHost: a\r\n\r\n")).await;
        let metrics = get("/metrics").await;
        assert!(metrics.starts_with("HTTP/1.1 200 OK\r\n"), "{metrics}");
        assert!(metrics.ends_with("\r\n\r\n# HELP a_total All.\n# TYPE a_total counter\na_total 1\n"));
        assert!(get("/metrics?x=1").await.starts_with("HTTP/1.1 200 "));
        assert!(get("/-/healthy").await.starts_with("HTTP/1.1 200 "));
        let answer = get("/-/ready").await;
        assert!(answer.starts_with("HTTP/1.1 503 ") && answer.ends_with("it only starts\n"), "{answer}");
        ready.set(true);
        assert!(get("/-/ready").await.starts_with("HTTP/1.1 200 "));
        assert!(get("/").await.starts_with("HTTP/1.1 404 "));
        assert!(ask(address, "POST /metrics HTTP/1.1\r\n\r\n").await.starts_with("HTTP/1.1 405 "));
    })
    .await;
}

#[compio::test]
async fn test_a_bad_client_disturbs_no_other() {
    with_listener(&Cell::new(true), async |address| {
        let started = std::time::Instant::now();
        let mut slow = Vec::new();
        for _ in 0..3 * CONNECTIONS {
            slow.push(TcpStream::connect(address).await.expect("connects"));
        }
        let long = format!("GET /{} HTTP/1.1\r\n", "x".repeat(2 * MAX_REQUEST));
        let mut stream = TcpStream::connect(address).await.expect("connects");
        // It may hang up before it has read all
        let _ = stream.write_all(long).await;
        drop(stream);
        let answer = ask(address, "GET /-/healthy HTTP/1.1\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(started.elapsed() < PATIENCE, "it had to wait for the others");
    })
    .await;
}
