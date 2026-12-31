//! Several gateways that remember records, for the same objects. Each hears a moment later
//! of what the others have written, and sometimes not for a while.
#![cfg(compio_sim)]

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use compio::runtime::spawn;
use compio::time::sleep;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob::objects::ByteRange;
use ouroblob::objects::Client;
use ouroblob::objects::Condition;
use ouroblob::objects::Error;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::UploadOptions;
use ouroblob::objects::WriterOptions;
use ouroblob_catalog::MemoryCatalog;
use ouroblob_integration::BUCKET;
use ouroblob_integration::Content;
use ouroblob_integration::ObjectScene;
use ouroblob_integration::trust;
use ouroblob_meta::MemoryMeta;
use ouroblob_meta::MetaCache;

/// How long it takes at most until a gateway hears of a change.
const MAX_LAG: Duration = Duration::from_millis(100);
/// How long a gateway can answer with what is old while it hears of nothing.
const MAX_AGE: Duration = Duration::from_secs(10);
const GATEWAYS: usize = 3;

/// A gateway has two threads with the same cache.
struct Gateway {
    threads: [(Client<MemoryCatalog, MemoryMeta>, MemoryMeta); 2],
    /// Since when it hears of the changes again.
    hears_since: Cell<Instant>,
    is_cut_off: Cell<bool>,
}

/// An object, and what was done with it. Each time gets the next number, which its etag has.
struct Name {
    name: String,
    /// The gateway that changes it nearly always, so that the others only read it.
    changed_by: usize,
    /// The number of the last change that was confirmed, whether it was a deletion, and
    /// when. The oldest one was the last one before `MAX_AGE` ago.
    confirmed: RefCell<VecDeque<(u64, bool, Instant)>>,
    /// Goes up when a change begins and when it ends.
    changes: Cell<u64>,
    /// The newest that each gateway has returned or written.
    newest: [Cell<u64>; GATEWAYS],
}

impl Name {
    /// Returns the last change that was confirmed before `at`.
    fn before(&self, at: Instant) -> (u64, bool) {
        let confirmed = self.confirmed.borrow();
        let found = confirmed.iter().rev().find(|(_, _, when)| *when <= at);
        found.or(confirmed.front()).map_or((0, true), |(number, is_deletion, _)| (*number, *is_deletion))
    }
}

/// Returns how large the object with this number is: every other one is empty.
fn size_of(number: u64) -> u64 {
    number % 2 * 100
}

/// Changes an object again and again, each time through any gateway.
async fn change(gateways: Rc<Vec<Gateway>>, name: Rc<Name>) {
    for number in 1..=u64::MAX {
        sleep(Duration::from_micros(below(1 << below(20)))).await;
        let index = if chance(0.01) { below(GATEWAYS as u64) as usize } else { name.changed_by };
        let client = &gateways[index].threads[below(2) as usize].0;
        let (last, is_gone) = name.before(Instant::now());
        // Whatever is remembered, the condition counts for what is there
        let condition = match below(3) {
            0 if is_gone => Some(Condition::IfNotExists),
            0 => Some(Condition::IfMatch(last.to_string())),
            _ => None,
        };
        let etag = number.to_string();
        let content = Content { seed: number, size: size_of(number) };
        name.changes.set(name.changes.get() + 1);
        let is_deletion = chance(0.2);
        if is_deletion {
            client.object_delete(BUCKET, &name.name, None).await.expect("the store works");
        } else if chance(0.2) {
            let upload = client.upload_create(BUCKET, &name.name, UploadOptions::default()).await;
            let upload = upload.expect("the store works");
            let other = &gateways[if chance(0.1) { 0 } else { index }].threads[0].0;
            let mut part = other.upload_writer(&upload, 1).await.expect("the upload is there");
            part.write(content.bytes(0..content.size)).await.expect("the nodes work");
            part.close("part", None).await.expect("the store works");
            let parts = [(1, "part".to_owned())];
            let made = client.upload_complete(&upload, &parts, etag, None, condition.as_ref()).await;
            made.expect("nobody else writes it");
        } else {
            let options = WriterOptions { condition, ..WriterOptions::default() };
            let writer = client.object_writer(BUCKET, &name.name, options).await;
            let mut writer = writer.expect("the bucket is there");
            writer.write(content.bytes(0..content.size)).await.expect("the nodes work");
            writer.close(etag, None).await.expect("nobody else writes it");
        }
        name.changes.set(name.changes.get() + 1);
        let newest = &name.newest[index];
        newest.set(newest.get().max(number));
        let mut confirmed = name.confirmed.borrow_mut();
        confirmed.push_back((number, is_deletion, Instant::now()));
        while confirmed.get(1).is_some_and(|(_, _, at)| at.elapsed() > 2 * MAX_AGE) {
            confirmed.pop_front();
        }
    }
}

/// Reads any object through any gateway, and checks that it isn't too old.
async fn read(gateways: &[Gateway], names: &[Rc<Name>]) {
    let index = below(GATEWAYS as u64) as usize;
    let (gateway, name) = (&gateways[index], &names[below(names.len() as u64) as usize]);
    let client = &gateway.threads[below(2) as usize].0;
    let (started, newest, changes) = (Instant::now(), name.newest[index].get(), name.changes.get());
    let hears = !gateway.is_cut_off.get() && gateway.hears_since.get().elapsed() > MAX_LAG;
    let lag = if hears { MAX_LAG } else { MAX_AGE };
    let (oldest, _) = started.checked_sub(lag).map_or((0, true), |at| name.before(at));
    let etag = if chance(0.5) {
        client.object_head(BUCKET, &name.name).await.map(|object| object.etag)
    } else {
        // There is nothing in this range if the object is empty
        let range = chance(0.5).then_some(ByteRange::From(50));
        let bytes = if range.is_some() { 50 } else { 0 };
        let options = ReaderOptions { range };
        match client.object_reader(BUCKET, &name.name, options).await {
            Ok(reader) => {
                let (etag, size) = (reader.object().etag.clone(), reader.object().size);
                let content = Content { seed: etag.parse().expect("a number"), size };
                content.check(reader, bytes..size).await.map(|()| etag)
            }
            Err(error) => Err(error),
        }
    };
    match etag {
        Ok(etag) => {
            let number = etag.parse().expect("a number");
            assert!(number >= newest, "{number} after {newest} through the same gateway");
            assert!(number >= oldest, "{number} long after {oldest}, hears: {hears}");
            name.newest[index].set(name.newest[index].get().max(number));
        }
        // A refusal is never from what is remembered
        Err(error @ (Error::NoSuchObject { .. } | Error::OutsideRange { .. })) => {
            if changes % 2 == 0 && changes == name.changes.get() {
                let (number, is_gone) = name.before(Instant::now());
                let is_right = match error {
                    Error::NoSuchObject { .. } => is_gone,
                    _ => !is_gone && size_of(number) == 0,
                };
                assert!(is_right, "{error} is wrong for {number}, and was all the time");
            }
        }
        Err(error) => panic!("can't read {}: {error:?}", name.name),
    }
}

#[compio_sim::test]
async fn test_gateways_return_nothing_that_is_too_old() {
    let scene = ObjectScene::start(3, 3).await;
    let gateway = |_| {
        let cache = MetaCache::new(100_000);
        let thread = || {
            let meta = scene.store.connect_with(cache.clone());
            (Client::new(MemoryCatalog::new(meta.clone()), meta.clone(), "a").with_trust(trust()), meta)
        };
        Gateway {
            threads: [thread(), thread()],
            hears_since: Cell::new(Instant::now()),
            is_cut_off: Cell::new(false),
        }
    };
    let gateways: Rc<Vec<_>> = Rc::new((0..GATEWAYS).map(gateway).collect());
    let name = |index: u64| {
        let (confirmed, changes, newest) = Default::default();
        let changed_by = index as usize % GATEWAYS;
        Rc::new(Name { name: format!("object{index}"), changed_by, confirmed, changes, newest })
    };
    let names: Vec<_> = (0..4).map(name).collect();
    let mut tasks: Vec<_> = names.iter().map(|name| spawn(change(gateways.clone(), name.clone()))).collect();
    for index in 0..GATEWAYS {
        let gateways = gateways.clone();
        // Only the first thread listens, for both
        tasks.push(spawn(async move {
            let gateway = &gateways[index];
            loop {
                sleep(Duration::from_micros(below(MAX_LAG.as_micros() as u64 / 2))).await;
                if chance(0.005) {
                    gateway.is_cut_off.set(true);
                    sleep(Duration::from_secs(below(20))).await;
                    gateway.hears_since.set(Instant::now());
                    gateway.is_cut_off.set(false);
                }
                let heard = gateway.threads[0].1.hear(usize::MAX);
                assert!(heard < 1_000_000, "it has to end");
            }
        }));
    }
    for _ in 0..5 {
        let (gateways, names) = (gateways.clone(), names.clone());
        tasks.push(spawn(async move {
            loop {
                sleep(Duration::from_micros(below(1 << below(19)))).await;
                read(&gateways, &names).await;
            }
        }));
    }
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(25) {
        sleep(Duration::from_millis(100)).await;
        assert!(tasks.iter().all(|task| !task.is_finished()), "one of them has failed");
    }
    let changed: u64 = names.iter().map(|name| name.changes.get()).sum();
    assert!(changed > 100, "{changed}");
}
