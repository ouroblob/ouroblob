//! Clients that store objects through the gateways of a cluster for a day, while somebody else
//! disturbs it, and know what must be in each. The environment says how: see
//! `skills/testing/SKILL.md`.

use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::process::ExitCode;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::Runtime;
use compio::time::sleep;
use futures_util::FutureExt;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_test_s3::Day;
use ouroblob_test_s3::DayOptions;
use ouroblob_test_s3::S3Clients;
use ouroblob_test_s3::variable;

fn main() -> ExitCode {
    Runtime::new().expect("a runtime").block_on(run())
}

async fn run() -> ExitCode {
    let start = Instant::now();
    let time = Duration::from_secs(variable("OUROBLOB_DAY_SECONDS", Some(600)));
    let options = DayOptions {
        clients: variable("OUROBLOB_DAY_CLIENTS", Some(16)),
        keep: variable("OUROBLOB_DAY_KEEP_MIB", Some(20 << 10)) << 20,
        rate: variable("OUROBLOB_DAY_KIB_PER_SECOND", Some(1024)) << 10,
        largest: variable("OUROBLOB_DAY_LARGEST_MIB", Some(256)) << 20,
        pause: Duration::from_millis(variable("OUROBLOB_DAY_PAUSE_MS", Some(1000))),
        patience: Duration::from_secs(variable("OUROBLOB_DAY_PATIENCE", Some(3600))),
    };
    let tell_every = Duration::from_secs(variable("OUROBLOB_DAY_TELL_SECONDS", Some(60)));
    // Objects of an earlier run may be left
    let seed = variable("OUROBLOB_DAY_SEED", Some(fastrand::u64(..)));
    let (clients, endpoints) = S3Clients::from_environment("day", seed);
    let day = Day::new(&clients, options, &format!("{seed:016x}/"));
    eprintln!("the seed is {seed}: {options:?}, for {} s", time.as_secs());

    let work = async {
        if !clients.make_bucket(options.patience).await {
            return Err("no bucket can be made".to_owned());
        }
        day.work(time).await;
        println!("state: after {} s: {}. Now all is checked", start.elapsed().as_secs(), day.numbers());
        day.check_all().await;
        let numbers = day.numbers();
        match day.wrong().first() {
            Some(first) => Err(format!("{} wrong answers, the first: {first}", numbers.wrong)),
            None if numbers.written == 0 || numbers.reads == 0 => Err("nothing was done".to_owned()),
            None => Ok(()),
        }
    };
    let work = async {
        let end = AssertUnwindSafe(work).catch_unwind().await;
        end.unwrap_or_else(|_| Err("the program itself has failed: see above".to_owned()))
    };
    let tell = async {
        loop {
            sleep(tell_every).await;
            println!("state: after {} s: {}", start.elapsed().as_secs(), day.numbers());
        }
    };
    let follow = pin!(clients.follow(&endpoints));
    let result = match select(pin!(work), select(follow, pin!(tell))).await {
        Either::Left((result, _)) => result,
        Either::Right(_) => unreachable!("these never end"),
    };
    let what = format!("{}, in {} s", day.numbers(), start.elapsed().as_secs());
    match result {
        Ok(()) => {
            println!("result: ok. {what}");
            ExitCode::SUCCESS
        }
        Err(reason) => {
            println!("result: FAILED. {what}: {reason}");
            ExitCode::FAILURE
        }
    }
}
