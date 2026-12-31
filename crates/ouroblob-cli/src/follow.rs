use std::convert::Infallible;
use std::ops::Range;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use compio::time::sleep;
use futures_util::future::Either;
use futures_util::future::select;

use crate::config_file::Access;
use crate::error::Error;
use crate::metrics::OwnCertificate;
use crate::stop::Hangups;

/// How often it looks whether the config has changed, or a file that it names.
const LOOK_EVERY: Duration = Duration::from_secs(10);

/// How often it tells that a certificate ends soon.
const TELL_EVERY: Duration = Duration::from_secs(24 * 3600);
/// When there should have been a new one for long. The alert of the chart has the same.
const SOON: Duration = Duration::from_secs(7 * 24 * 3600);

/// Returns how long a certificate still counts, if that isn't long. Some count only for days, and
/// are replaced each time when a third of that is left.
fn ends_soon(validity: &Range<SystemTime>, now: SystemTime) -> Option<Duration> {
    let whole = validity.end.duration_since(validity.start).unwrap_or_default();
    let left = validity.end.duration_since(now).unwrap_or_default();
    (left < SOON.min(whole / 4)).then_some(left)
}

/// Reads the config at `path` again and again, and at once after a SIGHUP.
///
/// First `trust` takes who may use the program, whatever else is wrong with the config: whoever
/// is no longer in it must not be trusted any more. Then, if the config is another one than
/// `last`, `apply` takes the rest of what can change while the program runs. If something is
/// wrong with that, the rest goes on as before.
pub(crate) async fn follow<C: PartialEq>(
    path: &Path,
    mut last: C,
    mut hangups: Hangups,
    trust: impl Fn(&Access) -> Result<(), Error>,
    read: impl AsyncFn() -> Result<C, Error>,
    apply: impl Fn(&C) -> Result<(), Error>,
    certificates: impl Fn() -> Vec<OwnCertificate>,
) -> Infallible {
    let (mut failure, mut last_access, mut told) = (None, None, None::<Instant>);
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
        if told.is_none_or(|told| told.elapsed() >= TELL_EVERY) {
            for (of, validity) in certificates() {
                let Some(left) = validity.and_then(|validity| ends_soon(&validity, SystemTime::now())) else {
                    continue;
                };
                told = Some(Instant::now());
                let hours = left.as_secs() / 3600;
                let what = match of {
                    "oxia" => "the certificate for Oxia ends soon. A new one only counts after a restart",
                    _ => "a certificate ends soon, and nobody trusts this program then",
                };
                tracing::warn!(certificate = of, hours, "{what}");
            }
        }
        let trusted = async {
            let access = Access::read(path).await?;
            if last_access.as_ref() != Some(&access) {
                trust(&access)?;
                last_access = Some(access);
            }
            Ok::<_, Error>(())
        };
        if let Err(error) = trusted.await {
            // Each time, as somebody may believe to have locked others out
            last_access = None;
            tracing::error!(%error, "keys and secrets that were taken out of the config still count, as it can't be read");
        }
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
                    tracing::error!(%error, "goes on as before but for its keys and secrets, as something else is wrong with the new config");
                }
                failure = reason;
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/follow.rs"]
mod tests;
