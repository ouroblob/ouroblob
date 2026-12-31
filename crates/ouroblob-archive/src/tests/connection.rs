use std::net::Ipv4Addr;

use compio::net::TcpListener;

use super::*;

/// The connections to a server that only takes them.
async fn start(limit: usize) -> Rc<Connections> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.expect("listens");
    let port = listener.local_addr().expect("has one").port();
    spawn(async move {
        let mut all = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            all.push(stream);
        }
    })
    .detach();
    Rc::new(Connections::new("127.0.0.1".to_owned(), port, None, limit))
}

/// Whoever is given a connection in the moment in which it stops waiting takes none along.
#[compio::test]
async fn test_no_connection_is_lost_with_those_who_stop_waiting() {
    let connections = start(3).await;
    let hold = || async { connections.permit().await.expect("nobody refuses it") };
    for given in 0..=3 {
        let mut held = vec![hold().await, hold().await, hold().await];
        let mut waiting: Vec<_> = (0..3).map(|_| Box::pin(connections.permit())).collect();
        for wait in &mut waiting {
            assert!(futures_util::poll!(wait.as_mut()).is_pending());
        }
        // Some of them have got one already, and don't know it yet
        held.truncate(3 - given);
        drop(waiting);
        drop(held);
        assert_eq!(connections.free.get(), 3, "{given} were given");
    }
    // One that doesn't wait any more is passed over
    let held = vec![hold().await, hold().await, hold().await];
    let mut gone = Box::pin(connections.permit());
    let mut last = Box::pin(connections.permit());
    assert!(
        futures_util::poll!(gone.as_mut()).is_pending() && futures_util::poll!(last.as_mut()).is_pending()
    );
    drop(gone);
    drop(held);
    assert!(last.await.is_some());
    assert_eq!(connections.free.get(), 3);
}

#[compio::test]
async fn test_a_connection_that_was_idle_for_long_is_not_used_again() {
    let connections = start(9).await;
    let idle = || connections.idle.borrow().len();
    let get_old = || {
        let old = Instant::now().checked_sub(MAX_IDLE).expect("the machine runs for longer");
        connections.idle.borrow_mut().iter_mut().for_each(|(since, _)| *since = old);
    };
    let (first, second) = (connections.connect().await, connections.connect().await);
    connections.keep(first.expect("connects"));
    drop(connections.connect().await.expect("connects"));
    assert_eq!(idle(), 0, "it was used again");

    connections.keep(second.expect("connects"));
    get_old();
    let third = connections.connect().await.expect("connects");
    assert_eq!(idle(), 0, "the old one is dropped");
    let fourth = connections.connect().await.expect("connects");
    connections.keep(third);
    get_old();
    connections.keep(fourth);
    assert_eq!(idle(), 1, "keeping one drops the old ones");
}
