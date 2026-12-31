//! Clients that write, read, list and delete the same objects through the gateways of a
//! cluster that runs already, while somebody else kills its parts. All that they are told
//! must be true. The environment says how: see `skills/testing/SKILL.md`.

use std::cell::Cell;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::Runtime;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_test_history::Answer;
use ouroblob_test_history::Round;
use ouroblob_test_history::Workload;
use ouroblob_test_history::check;
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::variable;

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
    let time = Duration::from_secs(variable("OUROBLOB_CONSISTENCY_SECONDS", Some(600)));
    // A gateway that is cut off from Oxia remembers something for up to 10 seconds
    let staleness = Duration::from_millis(variable("OUROBLOB_CONSISTENCY_STALENESS_MS", Some(11_000)));
    // Without one, it writes some hundred GiB in a day
    let rest = Duration::from_secs(variable("OUROBLOB_CONSISTENCY_REST_SECONDS", Some(0)));
    // Clients on other machines may run at the same time, and earlier objects may be left
    let seed = variable("OUROBLOB_CONSISTENCY_SEED", Some(fastrand::u64(..)));
    let bucket: String = variable("OUROBLOB_CONSISTENCY_BUCKET", Some("consistency".to_owned()));
    let (clients, endpoints) = S3Clients::from_environment(&bucket, seed);
    let gateways = clients.gateways.borrow().len();
    let round = Round {
        gateways,
        clients: variable("OUROBLOB_CONSISTENCY_CLIENTS", Some(12)),
        requests: 100,
        objects: variable("OUROBLOB_CONSISTENCY_OBJECTS", Some(6)),
        is_mixed: variable("OUROBLOB_CONSISTENCY_MIXED", Some(0_u8)) > 0,
        pause: Duration::from_millis(400),
        patience: Duration::from_secs(variable("OUROBLOB_CONSISTENCY_PATIENCE", Some(600))),
    };
    let workload = Workload::new(clients, &format!("{seed:016x}/"));
    let clients = workload.target();
    eprintln!("the seed is {seed}: {round:?}");

    let work = async {
        assert!(clients.make_bucket(round.patience).await, "no bucket can be made");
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
            compio::time::sleep(rest).await;
        }
        Ok(())
    };
    match select(pin!(work), pin!(clients.follow(&endpoints))).await {
        Either::Left((result, _)) => result,
        Either::Right((never, _)) => match never {},
    }
}
