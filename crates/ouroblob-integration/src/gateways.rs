use std::cell::RefCell;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use compio::runtime::spawn;
use compio::time::sleep;
use compio::time::timeout;
use compio_sim::machine;
use compio_sim::machine::Machine;
use compio_sim::process;
use compio_sim::process::Process;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use futures_channel::mpsc;
use futures_channel::oneshot;
use futures_util::StreamExt;
use futures_util::future::join;
use ouroblob::objects::ByteRange;
use ouroblob::objects::CatalogError;
use ouroblob::objects::Client;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::RecordCatalog;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MemoryStore;
use ouroblob_test_history::Answer;
use ouroblob_test_history::Condition;
use ouroblob_test_history::Content;
use ouroblob_test_history::Target;

use crate::BUCKET;
use crate::LossyStore;
use crate::StoreFaults;
use crate::trust;

type Gateway = Client<RecordCatalog<LossyStore>, LossyStore>;
/// What a gateway does for a client.
type Job = Box<dyn FnOnce(Gateway) -> Pin<Box<dyn Future<Output = ()>>>>;

/// How long a client waits for an answer.
const PATIENCE: Duration = Duration::from_secs(30);

/// A process that stores objects for clients, on a machine of its own.
#[derive(Clone, Debug)]
pub struct GatewayProcess {
    machine: Machine,
    process: Process,
    /// The connection to the store of the process that was started last.
    session: Rc<RefCell<Option<MemoryMeta>>>,
    jobs: Rc<RefCell<Option<mpsc::UnboundedSender<Job>>>>,
    /// What goes wrong between it and the store.
    pub faults: Rc<StoreFaults>,
}

impl GatewayProcess {
    /// Starts it.
    pub fn start(store: &MemoryStore, id: usize) -> Self {
        let machine = machine::add(format!("gateway{id}"), machine::add_datacenter());
        let (session, jobs, faults) = <(Rc<RefCell<_>>, Rc<RefCell<_>>, Rc<StoreFaults>)>::default();
        let (store, last, sender, wrong) = (store.clone(), session.clone(), jobs.clone(), faults.clone());
        let main = move || {
            let meta = store.connect();
            *last.borrow_mut() = Some(meta.clone());
            let (new, mut jobs) = mpsc::unbounded::<Job>();
            *sender.borrow_mut() = Some(new);
            let store = LossyStore::new(meta, wrong.clone());
            async move {
                let gateway = Client::new(RecordCatalog::new(store.clone()), store, "a").with_trust(trust());
                while let Some(job) = jobs.next().await {
                    spawn(job(gateway.clone())).detach();
                }
            }
        };
        let process = process::Builder::new(format!("gateway{id}")).machine(machine).spawn(main);
        Self { machine, process, session, jobs, faults }
    }

    /// Returns the machine that it runs on.
    pub fn machine(&self) -> Machine {
        self.machine
    }

    /// Ends the process, as a crash does. Nothing goes on that it was doing.
    pub fn kill(&self) {
        process::kill(self.process);
    }

    /// Starts it again after that.
    pub fn restart(&self) {
        process::restart(self.process);
    }

    /// Takes the connection to the store away, or gives it back.
    pub fn set_store_away(&self, away: bool) {
        self.session.borrow().iter().for_each(|session| session.set_away(away));
    }

    /// Lets it do something. Returns nothing if there is no answer. It can be done all the
    /// same.
    pub async fn ask<T: 'static>(&self, work: impl AsyncFnOnce(Gateway) -> T + 'static) -> Option<T> {
        // Some clients go away before that
        let patience = if chance(0.03) { Duration::from_millis(below(1000)) } else { PATIENCE };
        sleep(Duration::from_micros(below(1000))).await;
        let (sender, answer) = oneshot::channel();
        let job: Job = Box::new(move |gateway| {
            Box::pin(async move {
                // The client may be gone
                let _ = sender.send(work(gateway).await);
            })
        });
        self.jobs.borrow().as_ref()?.unbounded_send(job).ok()?;
        timeout(patience, answer).await.ok()?.ok()
    }
}

/// The clients of some gateways.
#[derive(Clone, Debug)]
pub struct GatewayClients(pub Vec<GatewayProcess>);

/// Returns what a client hears of a change.
fn answer(result: Result<(), Error>) -> Answer {
    match result {
        Ok(()) => Answer::Done,
        Err(Error::Catalog(CatalogError::ConditionFailed { .. })) => Answer::Refused,
        Err(Error::Catalog(CatalogError::NoSuchBucket { .. })) => {
            Answer::Damaged("the bucket is gone".to_owned())
        }
        // Each part was confirmed, and nobody has sent another one after that
        Err(Error::Catalog(CatalogError::InvalidPart { number })) => {
            Answer::Damaged(format!("part {number} is gone, or another one"))
        }
        Err(_) => Answer::Unknown,
    }
}

/// Every version has its number as its etag.
fn version(etag: &str) -> u64 {
    etag.parse().expect("all etags are numbers")
}

/// Cuts data into pieces as a client may send them.
fn pieces(content: Content, range: std::ops::Range<u64>) -> impl Iterator<Item = Bytes> {
    let step = 1 + below(3 << 20);
    range
        .clone()
        .step_by(step as usize)
        .map(move |start| Bytes::from(content.bytes(start..range.end.min(start + step))))
}

impl Target for GatewayClients {
    fn below(&self, limit: u64) -> u64 {
        below(limit)
    }

    async fn sleep(&self, duration: Duration) {
        sleep(duration).await;
    }

    async fn write(&self, gateway: usize, name: &str, version: u64, condition: Condition) -> Option<Answer> {
        let content = Content::of(version, 0);
        let gateway = &self.0[gateway];
        let condition = match condition {
            Condition::None => None,
            Condition::Absent => Some(ouroblob::objects::Condition::IfNotExists),
            Condition::Is(version) => Some(ouroblob::objects::Condition::IfMatch(version.to_string())),
        };
        let name = name.to_owned();
        let Some(middle) = content.first_part else {
            let write = async move |gateway: Gateway| {
                let options = WriterOptions { condition, ..WriterOptions::default() };
                let mut writer = gateway.object_writer(BUCKET, &name, options).await?;
                for piece in pieces(content, 0..content.size) {
                    writer.write(piece).await?;
                }
                writer.close(version.to_string(), None).await.map(|_| ())
            };
            return Some(gateway.ask(write).await.map_or(Answer::Unknown, answer));
        };

        let create = async move |gateway: Gateway| {
            gateway.upload_create(BUCKET, &name, UploadOptions::default()).await
        };
        let upload = gateway.ask(create).await?.ok()?;
        let mut parts = Vec::new();
        for (number, range) in [(2, middle..content.size), (1, 0..middle)] {
            // Sometimes there is another one before it with the same number
            let other = chance(0.2).then_some((Content { version: !version, ..content }, "other"));
            for (content, etag) in other.into_iter().chain([(content, "part")]) {
                let (upload, range) = (upload.clone(), range.clone());
                let write = async move |gateway: Gateway| {
                    let mut writer = gateway.upload_writer(&upload, number).await?;
                    for piece in pieces(content, range) {
                        writer.write(piece).await?;
                    }
                    writer.close(etag, None).await
                };
                gateway.ask(write).await?.ok()?;
            }
            parts.insert(0, (number, "part".to_owned()));
        }
        let end = chance(0.2);
        let abort = async |delay| {
            sleep(Duration::from_micros(below(delay))).await;
            let upload = upload.clone();
            gateway.ask(async move |gateway: Gateway| gateway.upload_abort(&upload).await).await
        };
        if end && chance(0.5) {
            abort(1).await;
            return None;
        }

        // Without an answer, it asks again, also elsewhere. Sometimes it does so at once
        let complete = async |gateway: &GatewayProcess| {
            let (upload, parts, condition) = (upload.clone(), parts.clone(), condition.clone());
            let complete = async move |gateway: Gateway| {
                let etag = version.to_string();
                gateway.upload_complete(&upload, &parts, etag, None, condition.as_ref()).await.map(|_| ())
            };
            gateway.ask(complete).await.map_or(Answer::Unknown, answer)
        };
        let other = &self.0[below(self.0.len() as u64) as usize];
        let mut answers = if end {
            vec![join(complete(gateway), abort(20_000)).await.0]
        } else if chance(0.3) {
            <[Answer; 2]>::from(join(complete(gateway), complete(other)).await).to_vec()
        } else {
            vec![complete(gateway).await]
        };
        while !answers.contains(&Answer::Done) && answers.contains(&Answer::Unknown) && answers.len() < 4 {
            sleep(Duration::from_millis(below(1000))).await;
            answers.push(complete(other).await);
        }
        let is_damaged = |answer: &&Answer| matches!(answer, Answer::Damaged(_));
        let all_refused = answers.iter().all(|answer| *answer == Answer::Refused);
        Some(match answers.iter().find(is_damaged) {
            Some(damaged) => damaged.clone(),
            None if answers.contains(&Answer::Done) => Answer::Done,
            None if all_refused => Answer::Refused,
            // The first try may have been done, and why the next one was refused
            None => Answer::Unknown,
        })
    }

    async fn delete(&self, gateway: usize, name: &str, condition: Condition) -> Answer {
        let name = name.to_owned();
        let etag = match condition {
            Condition::Is(version) => Some(version.to_string()),
            _ => None,
        };
        let delete =
            async move |gateway: Gateway| gateway.object_delete(BUCKET, &name, etag.as_deref()).await;
        self.0[gateway].ask(delete).await.map_or(Answer::Unknown, answer)
    }

    async fn read(&self, gateway: usize, name: &str) -> Answer {
        let name = name.to_owned();
        let read = async move |gateway: Gateway| -> Result<Answer, Error> {
            if chance(0.2) {
                let object = gateway.object_head(BUCKET, &name).await?;
                return Ok(Answer::Found(Some(version(&object.etag))));
            }
            // Nobody can know the size before
            let range = chance(0.3).then(|| {
                let start = below(8);
                ByteRange::Within(start..start + 1 + below(1 << below(24)))
            });
            let options = ReaderOptions { range: range.clone() };
            let mut reader = gateway.object_reader(BUCKET, &name, options).await?;
            let content = Content::of(version(&reader.object().etag), 0);
            let mut data = Vec::new();
            while let Some(piece) = reader.read().await? {
                data.extend_from_slice(&piece);
            }
            let range = range.map_or(Some(0..content.size), |range| range.resolve(content.size));
            let range = range.unwrap_or_default();
            Ok(if reader.object().size == content.size && data == content.bytes(range.clone()) {
                Answer::Found(Some(content.version))
            } else {
                Answer::Damaged(format!("{} bytes that aren't {range:?} of {content:?}", data.len()))
            })
        };
        match self.0[gateway].ask(read).await {
            Some(Ok(answer)) => answer,
            Some(Err(Error::NoSuchObject { .. })) => Answer::Found(None),
            Some(Err(Error::Catalog(CatalogError::NoSuchBucket { .. }))) => {
                Answer::Damaged("the bucket is gone".to_owned())
            }
            _ => Answer::Unknown,
        }
    }

    async fn list(&self, gateway: usize, prefix: &str) -> Option<BTreeMap<String, u64>> {
        let prefix = prefix.to_owned();
        let list = async move |gateway: Gateway| {
            let limit = [1, 3, 1000][below(3) as usize];
            let (mut found, mut after) = (BTreeMap::new(), Some(String::new()));
            while let Some(start_after) = after {
                let page = gateway.object_list(BUCKET, &prefix, "", &start_after, limit).await?;
                for (name, object) in page.objects {
                    let is_next = found.last_key_value().is_none_or(|(last, _)| *last < name);
                    assert!(is_next && name.starts_with(&prefix), "{name} after {found:?}");
                    found.insert(name, version(&object.etag));
                }
                after = page.next;
            }
            Ok::<_, Error>(found)
        };
        self.0[gateway].ask(list).await?.ok()
    }
}
