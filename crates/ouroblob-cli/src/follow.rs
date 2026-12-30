use std::convert::Infallible;
use std::pin::pin;
use std::time::Duration;

use compio::time::sleep;
use futures_util::future::Either;
use futures_util::future::select;

use crate::error::Error;
use crate::stop::Hangups;

/// How often it looks whether the config has changed, or a file that it names.
const LOOK_EVERY: Duration = Duration::from_secs(10);

/// Reads the config again and again, and at once after a SIGHUP. When it is another one than
/// `last`, `apply` takes from it what can change while the program runs. If something is wrong
/// with it, the program goes on as before.
pub(crate) async fn follow<C: PartialEq>(
    mut last: C,
    mut hangups: Hangups,
    read: impl AsyncFn() -> Result<C, Error>,
    apply: impl Fn(&C) -> Result<(), Error>,
) -> Infallible {
    let mut failure = None;
    loop {
        let is_asked = match select(pin!(hangups.next()), pin!(sleep(LOOK_EVERY))).await {
            Either::Left((Ok(()), _)) => true,
            // It can't hear signals, but look by itself
            Either::Left((Err(_), slept)) => {
                slept.await;
                false
            }
            Either::Right(_) => false,
        };
        let new =
            read().await.and_then(|new| if new == last { Ok(None) } else { apply(&new).map(|()| Some(new)) });
        match new {
            Ok(new) => {
                if new.is_some() || is_asked {
                    tracing::info!("has the keys, secrets and certificates that the config has now");
                }
                last = new.unwrap_or(last);
                failure = None;
            }
            // Once for each reason, or whenever somebody asks
            Err(error) => {
                let reason = Some(error.to_string());
                if is_asked || reason != failure {
                    tracing::warn!(%error, "goes on as before, as something is wrong with the new config");
                }
                failure = reason;
            }
        }
    }
}
