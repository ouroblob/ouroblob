use std::cell::RefCell;
use std::fmt;
use std::net::SocketAddr;
use std::ops::Range;
use std::pin::pin;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use compio::runtime::Runtime;
use futures_util::future::Either;
use futures_util::future::select;
use ouroblob_meta::OxiaOptions;
use ouroblob_metrics::Listener;
use ouroblob_metrics::Page;
use serde::Deserialize;

use crate::config_file;
use crate::error::Error;
use crate::logs;
use crate::wait::until_free;

/// Who can ask how the program is. Nothing in it is secret, but it says a lot about the cluster.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Metrics {
    #[serde(deserialize_with = "config_file::listen_address")]
    pub(crate) listen: SocketAddr,
}

type Write = Box<dyn Fn(&mut Page)>;
type Ready = Box<dyn Fn() -> Result<(), String>>;

/// What the program shows of itself. In the beginning it isn't ready.
pub(crate) struct Shown(RefCell<(Write, Ready)>);

impl fmt::Debug for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shown").finish_non_exhaustive()
    }
}

impl Shown {
    pub(crate) fn new() -> Self {
        Self(RefCell::new((Box::new(|_| {}), Box::new(|| Err("it starts".to_owned())))))
    }

    /// Shows this from now on. `ready` says why the program can't do its work, if it can't.
    pub(crate) fn set(
        &self,
        write: impl Fn(&mut Page) + 'static,
        ready: impl Fn() -> Result<(), String> + 'static,
    ) {
        *self.0.borrow_mut() = (Box::new(write), Box::new(ready));
    }

    /// Says that it stops. It still shows the rest.
    pub(crate) fn stop(&self) {
        self.0.borrow_mut().1 = Box::new(|| Err("it stops".to_owned()));
    }

    /// Does the work of the program, and answers whoever asks how it is if the config says where.
    pub(crate) async fn serve_while<T>(
        &self,
        metrics: Option<Metrics>,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let has_io_uring = Runtime::with_current(|runtime| runtime.driver_type().is_iouring());
        if has_io_uring {
            tracing::info!("uses io_uring");
        } else {
            tracing::warn!(
                "can't use io_uring, so a pool of threads reads and writes the files, which is slower. The \
                 container or the system forbids it: see `seccompProfile` of the Helm chart, or the sysctl \
                 kernel.io_uring_disabled"
            );
        }
        let Some(Metrics { listen }) = metrics else { return work.await };
        let failed = |source| Error::Metrics { address: listen, source };
        until_free(listen).await;
        let listener = Listener::bind(listen).await.map_err(failed)?;
        let page = || {
            let mut page = Page::default();
            let version = Page::label("version", env!("CARGO_PKG_VERSION"));
            page.gauge("ouroblob_info", "The version that runs.", [(version, 1.0)]);
            let help = "1 if it uses io_uring, and 0 if a pool of threads reads and writes the files.";
            page.gauge("ouroblob_io_uring", help, [(String::new(), f64::from(u8::from(has_io_uring)))]);
            process(&mut page);
            let help = "How many lines of the logs were left out, as nobody has read them in time.";
            page.counter("ouroblob_log_lines_left_out_total", help, [("", logs::left_out())]);
            (self.0.borrow().0)(&mut page);
            page
        };
        match select(pin!(work), pin!(listener.serve(page, || (self.0.borrow().1)()))).await {
            Either::Left((result, _)) => result,
            Either::Right(((), work)) => work.await,
        }
    }
}

/// A certificate of the program: whom it is for, and when it counts.
pub(crate) type OwnCertificate = (&'static str, Option<Range<SystemTime>>);

/// Returns the certificate that the program shows to Oxia, if it has one. It stays the same until the
/// program starts again.
pub(crate) fn certificate_for_oxia(oxia: &OxiaOptions) -> OwnCertificate {
    let own = oxia.tls.as_ref().and_then(|tls| tls.identity.as_ref());
    // Oxia would have refused one that nobody can read
    ("oxia", own.and_then(|(certificate, _)| ouroblob_trust::validity(certificate.as_bytes()).ok()))
}

/// Writes when the certificates of the program count.
pub(crate) fn certificates(page: &mut Page, certificates: &[OwnCertificate]) {
    let mut write = |name: &str, help: &str, time: fn(&Range<SystemTime>) -> SystemTime| {
        let times = certificates.iter().filter_map(|(of, validity)| {
            let since = time(validity.as_ref()?).duration_since(UNIX_EPOCH).unwrap_or_default();
            Some((Page::label("certificate", of), since.as_secs_f64()))
        });
        page.gauge(name, help, times.collect::<Vec<_>>());
    };
    let help = "Since when a certificate of this program counts, in seconds since 1970.";
    write("ouroblob_certificate_begins_timestamp_seconds", help, |validity| validity.start);
    let help = "When it ends. Nobody trusts the program from then on.";
    write("ouroblob_certificate_ends_timestamp_seconds", help, |validity| validity.end);
}

/// Writes what the process takes, with the names that all programs have for that.
#[allow(clippy::disallowed_methods, reason = "the kernel has this in memory")]
fn process(page: &mut Page) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let resident = status.lines().find_map(|line| line.strip_prefix("VmRSS:")?.split_whitespace().next());
    if let Some(kib) = resident.and_then(|kib| kib.parse::<f64>().ok()) {
        let help = "The memory of the process.";
        page.gauge("process_resident_memory_bytes", help, [(String::new(), kib * 1024.0)]);
    }
    if let Ok(files) = std::fs::read_dir("/proc/self/fd") {
        // One of them is that of this list
        let count = files.count().saturating_sub(1) as f64;
        page.gauge("process_open_fds", "The open files of the process.", [(String::new(), count)]);
    }
}
