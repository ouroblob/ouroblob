//! Runs a gateway whose store is in memory, to try it with any client:
//!
//! ```sh
//! cargo run -p ouroblob-gateway --example memory -- 127.0.0.1:9000 key:secret
//! ```
//!
//! There can be more keys. It prints where it listens, and runs until it is killed.
use std::env;
use std::error::Error;
use std::future::pending;

use compio::runtime::Runtime;
use ouroblob_gateway::AccessKey;
use ouroblob_gateway::MemoryStore;
use ouroblob_gateway::Server;
use ouroblob_gateway::ServerOptions;

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let address = args.next().ok_or("the address is missing")?.parse()?;
    let key = |text: String| {
        let (access_key, secret_key) = text.split_once(':')?;
        Some(AccessKey { access_key: access_key.to_owned(), secret_key: secret_key.to_owned() })
    };
    let keys = args.map(key).collect::<Option<Vec<_>>>().ok_or("a key is written as `key:secret`")?;
    if keys.is_empty() {
        return Err("nobody can use it without a key".into());
    }
    let store = MemoryStore::new();
    Runtime::new()?.block_on(async {
        let options = ServerOptions::new(address, keys);
        let server = Server::start(options, async move || Ok(store.clone())).await?;
        println!("{}", server.address());
        pending().await
    })
}
