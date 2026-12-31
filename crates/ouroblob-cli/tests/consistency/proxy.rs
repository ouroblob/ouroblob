use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::thread;
use std::time::Duration;

/// How long to wait before looking again whether a connection goes on.
const PAUSE: Duration = Duration::from_millis(20);

/// What happens to the connections of a proxy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    Works,
    /// Connections end, and there are no new ones.
    Cut,
    /// Connections stay, but nothing arrives until later.
    Stalled,
}

/// The network between two processes, which a test can disturb. Its threads end with the
/// process.
#[derive(Clone)]
pub struct Proxy {
    pub address: String,
    state: Arc<Mutex<(Network, Vec<TcpStream>)>>,
}

impl Proxy {
    /// Passes everything on to `target`.
    pub fn start(target: String) -> Self {
        let listener = TcpListener::bind("127.0.0.2:0").expect("a free port");
        let address = listener.local_addr().expect("its address").to_string();
        let state = Arc::new(Mutex::new((Network::Works, Vec::new())));
        let proxy = Self { address, state };
        let shared = proxy.clone();
        thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                let Ok(server) = TcpStream::connect(&target) else { continue };
                let both = [client, server].map(|stream| (stream.try_clone(), stream));
                let [(Ok(from_client), client), (Ok(from_server), server)] = both else { continue };
                let mut state = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
                if state.0 == Network::Cut {
                    continue;
                }
                state.1.extend([&client, &server].map(|stream| stream.try_clone().expect("a copy")));
                drop(state);
                for (from, to) in [(from_client, server), (from_server, client)] {
                    let proxy = shared.clone();
                    thread::spawn(move || proxy.pass(from, to));
                }
            }
        });
        proxy
    }

    pub fn get(&self) -> Network {
        self.state.lock().unwrap_or_else(PoisonError::into_inner).0
    }

    pub fn set(&self, network: Network) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.0 = network;
        if network == Network::Cut {
            for stream in state.1.drain(..) {
                // Many have ended before
                let _ = stream.shutdown(Shutdown::Both);
            }
        }
    }

    fn pass(&self, mut from: TcpStream, mut to: TcpStream) {
        let mut data = vec![0; 64 << 10];
        while let Ok(length @ 1..) = from.read(&mut data) {
            while self.state.lock().unwrap_or_else(PoisonError::into_inner).0 == Network::Stalled {
                thread::sleep(PAUSE);
            }
            if to.write_all(&data[..length]).is_err() {
                break;
            }
        }
        // Whatever ended it, the other side should hear it
        let _ = (from.shutdown(Shutdown::Read), to.shutdown(Shutdown::Write));
    }
}
