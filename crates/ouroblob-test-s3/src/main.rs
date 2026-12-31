//! Clients that write, read, list and delete the same objects through the gateways of a
//! cluster that runs already, while somebody else kills its parts. All that they are told
//! must be true. The environment says how: see `skills/testing/SKILL.md`.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::process::ExitCode;
use std::str::FromStr;
use std::time::Duration;
use std::time::Instant;

use compio::net::ToSocketAddrsAsync;
use compio::runtime::Runtime;
use compio::time::sleep;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_test_history::Answer;
use ouroblob_test_history::Round;
use ouroblob_test_history::Workload;
use ouroblob_test_history::check;
use ouroblob_test_s3::S3Clients;

/// How often the addresses of the gateways are looked up.
const LOOK_UP: Duration = Duration::from_secs(1);

/// Returns a variable of the environment, or what it is without it.
fn variable<T: FromStr<Err: Debug>>(name: &str, default: Option<T>) -> T {
    match std::env::var(name) {
        Ok(value) => value.parse().unwrap_or_else(|error| panic!("{name}={value}: {error:?}")),
        Err(_) => default.unwrap_or_else(|| panic!("{name} must be set")),
    }
}

fn main() -> ExitCode {
    let start = Instant::now();
    // Rounds, requests, and those with an answer
    let done = Cell::new((0, 0, 0));
    let run = || Runtime::new().expect("a runtime").block_on(run(&done));
    let result = catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|panic| {
        let text = panic.downcast_ref::<String>().map(String::as_str);
        Err(text.or_else(|| panic.downcast_ref().copied()).unwrap_or("a panic").to_owned())
    });
    let (rounds, requests, answered) = done.get();
    let what = format!(
        "{rounds} rounds, {requests} answers about objects, {answered} of them known, in {} s",
        start.elapsed().as_secs()
    );
    match result {
        Ok(()) if rounds > 0 => {
            println!("result: ok. {what}");
            ExitCode::SUCCESS
        }
        Ok(()) => {
            println!("result: FAILED. There was no time for a round");
            ExitCode::FAILURE
        }
        Err(reason) => {
            println!("result: FAILED. After {what}: {}", reason.lines().next().unwrap_or_default());
            ExitCode::FAILURE
        }
    }
}

async fn run(done: &Cell<(u64, usize, usize)>) -> Result<(), String> {
    let endpoints: String = variable("OUROBLOB_ENDPOINTS", None);
    let endpoints: Vec<_> = endpoints
        .split(',')
        .map(|endpoint| endpoint.trim().trim_start_matches("http://").trim_end_matches('/').to_owned())
        .collect();
    let gateways = variable("OUROBLOB_GATEWAYS", Some(endpoints.len()));
    let time = Duration::from_secs(variable("OUROBLOB_CONSISTENCY_SECONDS", Some(600)));
    // A gateway that is cut off from Oxia remembers something for up to 10 seconds
    let staleness = Duration::from_millis(variable("OUROBLOB_CONSISTENCY_STALENESS_MS", Some(11_000)));
    // Clients on other machines may run at the same time, and earlier objects may be left
    let seed = variable("OUROBLOB_CONSISTENCY_SEED", Some(fastrand::u64(..)));
    let round = Round {
        gateways,
        clients: variable("OUROBLOB_CONSISTENCY_CLIENTS", Some(12)),
        requests: 100,
        objects: variable("OUROBLOB_CONSISTENCY_OBJECTS", Some(6)),
        is_mixed: variable("OUROBLOB_CONSISTENCY_MIXED", Some(0_u8)) > 0,
        pause: Duration::from_millis(400),
        patience: Duration::from_secs(variable("OUROBLOB_CONSISTENCY_PATIENCE", Some(600))),
    };
    let clients = S3Clients {
        gateways: RefCell::new(vec![None; gateways]),
        bucket: variable("OUROBLOB_CONSISTENCY_BUCKET", Some("consistency".to_owned())),
        access_key: variable("AWS_ACCESS_KEY_ID", None),
        secret_key: variable("AWS_SECRET_ACCESS_KEY", None),
        random: RefCell::new(fastrand::Rng::with_seed(seed)),
        versions: RefCell::default(),
        answers: RefCell::default(),
    };
    let workload = Workload::new(clients, &format!("{seed:016x}/"));
    let clients = workload.target();
    eprintln!("the seed is {seed}: {round:?}");

    // Each address is the same gateway for good, so that it can't be taken for another one
    // that knows less. A new one takes the place of one that is gone
    let look_up = async {
        let mut places = HashMap::<SocketAddr, usize>::new();
        loop {
            let mut found = HashSet::new();
            for endpoint in &endpoints {
                // It may have none right now
                if let Ok(addresses) = endpoint.to_socket_addrs_async().await {
                    found.extend(addresses);
                }
            }
            let mut now = vec![None; gateways];
            let (known, new): (Vec<_>, Vec<_>) =
                found.into_iter().partition(|address| places.contains_key(address));
            for address in known.into_iter().chain(new) {
                let free = || now.iter().position(Option::is_none);
                let Some(place) = places.get(&address).copied().or_else(free) else { continue };
                if now[place].is_none() {
                    now[place] = Some(address);
                    if places.insert(address, place).is_none() {
                        eprintln!("gateway {place} is at {address}");
                    }
                }
            }
            clients.gateways.replace(now);
            sleep(LOOK_UP).await;
        }
    };
    let work = async {
        let end = Instant::now() + round.patience;
        while !matches!(clients.send(0, "PUT", "", &[], &[], Vec::new()).await, Some(made) if [200, 409].contains(&made.status))
        {
            assert!(Instant::now() < end, "no bucket can be made");
            sleep(Duration::from_secs(1)).await;
        }
        let end = Instant::now() + time;
        while Instant::now() < end {
            let events = workload.round(round, async {}).await;
            check(&events, staleness).map_err(|wrong| {
                eprintln!("{wrong}");
                format!("{}: {}", wrong.name, wrong.reason)
            })?;
            let answered = events.iter().filter(|event| event.answer != Answer::Unknown).count();
            done.update(|(rounds, requests, known)| (rounds + 1, requests + events.len(), known + answered));
            eprintln!("{:?} rounds, requests and known answers: all right", done.get());
            workload.forget(&events).await;
        }
        Ok(())
    };
    match select(pin!(work), pin!(look_up)).await {
        Either::Left((result, _)) => result,
        Either::Right((never, _)) => never,
    }
}
