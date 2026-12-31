use std::cell::Cell;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::Pin;
use std::pin::pin;
use std::rc::Rc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use futures_util::FutureExt;
use futures_util::future::poll_fn;

use super::*;

const KEY: &str = "a";

fn cache(limit: u64) -> (MetaCache, Listening) {
    let cache = MetaCache::new(limit);
    let listening = cache.listen().expect("nobody listens yet");
    listening.set_on(true);
    (cache, listening)
}

/// Returns whether it remembers a record.
#[cfg(not(compio_sim))]
pub(crate) fn knows(cache: &MetaCache, key: &str) -> bool {
    cache.lock().get(key).is_some()
}

fn record(key: &str, version: i64) -> StoredRecord {
    let value = Bytes::from(version.to_string());
    StoredRecord { key: key.to_owned(), value, version: RecordVersion(version) }
}

/// Reads a record through the cache, and returns its version and whether the store was
/// asked.
fn read(cache: &MetaCache, key: &str, there: Option<i64>) -> (Option<i64>, bool) {
    let is_asked = Cell::new(false);
    let real = async || {
        is_asked.set(true);
        Ok(there.map(|version| record(key, version)))
    };
    let found = cache.read(key, real).now_or_never().expect("it doesn't wait").expect("it works");
    (found.map(|found| found.version.0), is_asked.get())
}

/// Does nothing, once.
async fn step() {
    let mut is_done = false;
    poll_fn(|_| if std::mem::replace(&mut is_done, true) { Poll::Ready(()) } else { Poll::Pending }).await;
}

#[test]
fn test_it_remembers_a_record_until_it_changes_but_never_that_there_is_none() {
    let (cache, _listening) = cache(10_000);
    assert_eq!(read(&cache, KEY, None), (None, true));
    assert_eq!(read(&cache, KEY, Some(1)), (Some(1), true));
    assert_eq!(read(&cache, KEY, Some(2)), (Some(1), false));
    cache.note_changed("b", Some(2));
    cache.note_changed(KEY, Some(1));
    assert_eq!(read(&cache, KEY, Some(2)), (Some(1), false), "it knows that one already");
    for change in [Some(2), None] {
        cache.note_changed(KEY, change);
        assert_eq!(read(&cache, KEY, Some(2)), (Some(2), true));
    }
    cache.clear();
    assert_eq!(read(&cache, KEY, Some(3)), (Some(3), true));
}

#[test]
fn test_it_remembers_nothing_while_nobody_listens() {
    let (cache, listening) = cache(10_000);
    assert!(cache.listen().is_none(), "one is enough");
    read(&cache, KEY, Some(1));
    drop(listening);
    assert_eq!(read(&cache, KEY, Some(2)), (Some(2), true));
    let early = cache.begin(KEY, true);
    let listening = cache.listen().expect("nobody listens any more");
    listening.set_on(true);
    early.end(Outcome::Is(&record(KEY, 2)));
    assert_eq!(read(&cache, KEY, Some(3)), (Some(3), true), "it may have changed before");
    assert_eq!(read(&cache, KEY, Some(4)), (Some(3), false));
}

#[test]
fn test_the_ones_not_used_for_the_longest_time_go_when_it_is_full() {
    let limit = 10 * (OVERHEAD + 3);
    let (cache, _listening) = cache(limit);
    for version in 10..30 {
        read(&cache, &version.to_string(), Some(version));
        read(&cache, "10", Some(1));
        assert!(cache.lock().used <= limit);
    }
    assert_eq!(read(&cache, "10", Some(1)), (Some(10), false));
    let left = (10..30).filter(|version| cache.lock().records.peek(version.to_string().as_str()).is_some());
    assert_eq!(left.collect::<Vec<_>>(), [10, 22, 23, 24, 25, 26, 27, 28, 29]);
    let large = StoredRecord { value: vec![0; 2000].into(), ..record("large", 1) };
    cache.begin("large", false).end(Outcome::Is(&large));
    assert!(cache.lock().records.peek("large").is_none(), "it would leave no room for others");
}

#[test]
fn test_several_reads_at_once_are_one() {
    let (cache, _listening) = cache(10_000);
    let asked = Cell::new(0);
    let answer = Cell::new(None);
    let real = async || {
        asked.set(asked.get() + 1);
        poll_fn(|_| answer.take().map_or(Poll::Pending, Poll::Ready)).await
    };
    let mut reads: Vec<_> = (0..5).map(|_| Box::pin(cache.read(KEY, real))).collect();
    let mut poll_all = || reads.iter_mut().filter_map(|read| read.now_or_never()).collect::<Vec<_>>();
    assert!(poll_all().is_empty());
    assert_eq!(asked.get(), 1);
    answer.set(Some(Ok(Some(record(KEY, 1)))));
    let found = poll_all();
    assert!(found.len() == 5 && found.iter().all(|found| matches!(found, Ok(Some(_)))), "{found:?}");
    assert_eq!(asked.get(), 1);

    // An error is one for all, and the next read asks again
    cache.clear();
    let mut reads: Vec<_> = (0..2).map(|_| Box::pin(cache.read(KEY, real))).collect();
    assert!(reads.iter_mut().all(|read| read.now_or_never().is_none()));
    answer.set(Some(Err(Error::Unreachable("away".into()))));
    let failed = reads.iter_mut().map(|read| read.now_or_never().expect("has an answer"));
    assert!(failed.into_iter().all(|failed| matches!(failed, Err(Error::Unreachable(_)))));
    assert_eq!(asked.get(), 2);

    // Whoever asks may give up, or hear that there is nothing: then another one asks
    let mut reads: VecDeque<_> = (0..2).map(|_| Box::pin(cache.read(KEY, real))).collect();
    assert!(reads.iter_mut().all(|read| read.now_or_never().is_none()));
    drop(reads.pop_front());
    assert!(reads[0].as_mut().now_or_never().is_none());
    assert_eq!(asked.get(), 4);
    reads.push_back(Box::pin(cache.read(KEY, real)));
    assert!(reads[1].as_mut().now_or_never().is_none());
    answer.set(Some(Ok(None)));
    assert!(matches!(reads[0].as_mut().now_or_never(), Some(Ok(None))));
    assert!(reads[1].as_mut().now_or_never().is_none(), "it may have been created since that read began");
    assert_eq!(asked.get(), 5);
    answer.set(Some(Ok(Some(record(KEY, 5)))));
    assert!(matches!(reads[1].as_mut().now_or_never(), Some(Ok(Some(_)))));
}

#[test]
fn test_a_new_record_is_found_also_while_older_reads_go_on() {
    let (cache, _listening) = cache(10_000);
    let real = async |found: Option<StoredRecord>| {
        step().await;
        Ok(found)
    };
    // Both have asked before the record was there
    let mut old = pin!(cache.read(KEY, async || real(None).await));
    let mut fresh = pin!(cache.read_now(KEY, async || real(None).await));
    assert!(old.as_mut().now_or_never().is_none() && fresh.as_mut().now_or_never().is_none());
    let mut new = pin!(cache.read(KEY, async || real(Some(record(KEY, 1))).await));
    assert!(new.as_mut().now_or_never().is_none());
    assert!(matches!(old.as_mut().now_or_never(), Some(Ok(None))));
    assert!(new.as_mut().now_or_never().is_none());
    assert!(matches!(fresh.as_mut().now_or_never(), Some(Ok(None))));
    assert!(matches!(new.as_mut().now_or_never(), Some(Ok(Some(_)))));
}

#[test]
fn test_nobody_waits_for_a_read_that_is_too_old() {
    let (cache, _listening) = cache(10_000);
    let asked = Cell::new(0);
    let real = async || {
        asked.set(asked.get() + 1);
        std::future::pending().await
    };
    let mut stuck = pin!(cache.read(KEY, real));
    assert!(stuck.as_mut().now_or_never().is_none());
    let age = |age| {
        let mut state = cache.lock();
        state.calls.get_mut(KEY).expect("it goes on")[0].since = Stopwatch::started_before(age);
    };
    age(MAX_AGE / 2);
    let mut second = pin!(cache.read(KEY, real));
    assert!(second.as_mut().now_or_never().is_none());
    assert_eq!(asked.get(), 1, "it waits for the first one");
    age(MAX_AGE);
    let mut third = pin!(cache.read(KEY, real));
    assert!(third.as_mut().now_or_never().is_none());
    assert_eq!(asked.get(), 2, "it asks itself");
}

const KEYS: [&str; 4] = ["a", "b", "c", "d"];

/// A store with some records, which another process writes too.
#[derive(Default)]
struct Store {
    /// The number of the last write of all.
    count: Cell<i64>,
    /// The number of the last write of each, and whether the record is there.
    last: RefCell<[(i64, bool); 4]>,
    /// The number of the last write that has deleted each.
    gone: Cell<[i64; 4]>,
    /// The changes that this process hasn't heard of yet.
    unheard: RefCell<VecDeque<(&'static str, Option<i64>)>>,
}

impl Store {
    fn write(&self, index: usize, is_there: bool) -> Option<StoredRecord> {
        let last = self.count.get() + 1;
        self.count.set(last);
        self.last.borrow_mut()[index] = (last, is_there);
        if !is_there {
            let mut gone = self.gone.get();
            gone[index] = last;
            self.gone.set(gone);
        }
        let version = is_there.then_some(last);
        self.unheard.borrow_mut().push_back((KEYS[index], version));
        self.get(index)
    }

    fn get(&self, index: usize) -> Option<StoredRecord> {
        let (last, is_there) = self.last.borrow()[index];
        is_there.then(|| record(KEYS[index], last))
    }
}

#[test]
fn test_it_never_returns_what_is_older_than_what_was_returned_or_written_before() {
    let mut state = 1_u64;
    let mut next = move |end: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state >> 40).expect("it has 24 bits") % end
    };
    let mut remembered = 0;
    for round in 0..30_000 {
        let ((cache, _listening), store) = (cache(10_000), Rc::new(Store::default()));
        // The newest of each that this process has returned, listed or written, or that it is gone
        let newest = Rc::new([(); 4].map(|()| Cell::new(0)));
        let mut running: Vec<Pin<Box<dyn Future<Output = bool>>>> = Vec::new();
        // With few keys, more happens to each at once
        let keys = 1 + next(4);
        for _ in 0..60 {
            match next(6) {
                0 => drop(store.write(next(keys), next(4) > 0)),
                1 => {
                    let change = store.unheard.borrow_mut().pop_front();
                    if let Some((key, change)) = change {
                        cache.note_changed(key, change);
                    }
                }
                // It is given up, whatever it has done
                2 if next(10) == 0 && !running.is_empty() => drop(running.swap_remove(next(running.len()))),
                2 if running.len() < 6 => {
                    let (cache, store, newest) = (cache.clone(), Rc::clone(&store), Rc::clone(&newest));
                    let (kind, is_there) = (next(5), next(4) > 0);
                    let (index, limit) = (next(keys), 1 + next(3));
                    let end = index + 1 + next(4 - index);
                    let (key, before) = (KEYS[index], newest[index].get());
                    running.push(Box::pin(async move {
                        let (count, was_there) = (store.count.get(), store.get(index).is_some());
                        let is_asked = Cell::new(false);
                        let real = async || {
                            is_asked.set(true);
                            step().await;
                            let found = store.get(index);
                            step().await;
                            Ok(found)
                        };
                        let found = match kind {
                            0 => {
                                let write = cache.begin(key, false);
                                step().await;
                                let written = store.write(index, is_there);
                                let version = store.count.get();
                                step().await;
                                if let Some(written) = &written {
                                    write.end(Outcome::Is(written));
                                }
                                newest[index].set(newest[index].get().max(version));
                                return false;
                            }
                            1 => {
                                // One page of a list. Others may write before its answer is here
                                step().await;
                                let found = (index..end).filter_map(|index| store.get(index));
                                let found: Vec<_> = found.take(limit).collect();
                                let seen = *store.last.borrow();
                                step().await;
                                let after = KEYS.get(end).copied().unwrap_or("e");
                                cache.note_listed(key, after, limit, &found);
                                let last = found.last().filter(|_| found.len() == limit);
                                for index in index..end {
                                    if last.is_none_or(|last| KEYS[index] <= last.key.as_str()) {
                                        newest[index].set(newest[index].get().max(seen[index].0));
                                    }
                                }
                                return false;
                            }
                            2 => cache.read_now(key, real).await,
                            _ => cache.read(key, real).await,
                        };
                        let found = found.expect("it works").map(|found| found.version.0);
                        if let Some(version) = found {
                            assert!(version >= before, "{version} after {before} in round {round}");
                            newest[index].set(newest[index].get().max(version));
                        } else {
                            // That is never remembered, so it was so at some time since the read began
                            let was_gone = !was_there || store.gone.get()[index] > count;
                            assert!(was_gone, "nothing, but {key} was there all the time in round {round}");
                        }
                        !is_asked.get()
                    }));
                }
                _ if running.is_empty() => {}
                _ => {
                    let index = next(running.len());
                    if let Poll::Ready(is_remembered) =
                        running[index].as_mut().poll(&mut Context::from_waker(Waker::noop()))
                    {
                        remembered += usize::from(is_remembered);
                        drop(running.swap_remove(index));
                    }
                }
            }
        }
        drop(running);
        assert!(cache.lock().calls.is_empty());
    }
    assert!(remembered > 10_000, "{remembered}");
}

#[test]
fn test_what_a_list_does_not_have_is_gone() {
    let (cache, _listening) = cache(10_000);
    let remembered =
        |keys: &[&str]| -> Vec<bool> { keys.iter().map(|key| cache.lock().get(key).is_some()).collect() };
    let keys = ["a", "b", "c", "d", "e"];
    keys.iter().for_each(|key| _ = read(&cache, key, Some(1)));
    // One has changed, and another one is gone. The list doesn't say what comes after its limit
    cache.note_listed("b", "z", 2, &[record("b", 1), record("d", 2)]);
    assert_eq!(remembered(&keys), [true, true, false, false, true]);
    cache.note_listed("b", "e", 2, &[record("b", 1)]);
    assert_eq!(remembered(&keys), [true, true, false, false, true], "the end isn't in it");
    cache.note_listed("b", "z", 2, &[]);
    assert_eq!(remembered(&keys), [true, false, false, false, false]);
    assert_eq!(cache.lock().keys.len(), 1);

    // A read that began before the list has seen what is gone by now
    let early = cache.begin("c", true);
    cache.note_listed("b", "z", 2, &[]);
    early.end(Outcome::Is(&record("c", 1)));
    assert_eq!(remembered(&["c"]), [false]);
}

#[test]
fn test_it_shows_how_often_it_was_of_use() {
    // Other tests add to them at the same time
    let shown = |cache: &MetaCache, line: &str| -> f64 {
        let mut page = Page::default();
        cache.metrics(&mut page);
        let text = page.into_text();
        let value = text.lines().find_map(|found| found.strip_prefix(line)?.strip_prefix(' '));
        value.unwrap_or_else(|| panic!("{line} is not in\n{text}")).parse().expect("a number")
    };
    const HIT: &str = "ouroblob_cache_reads_total{result=\"hit\"}";
    const MISS: &str = "ouroblob_cache_reads_total{result=\"miss\"}";
    let (cache, _listening) = cache(10_000);
    let before = (shown(&cache, HIT), shown(&cache, MISS));
    read(&cache, KEY, Some(1));
    read(&cache, KEY, Some(1));
    assert!(shown(&cache, HIT) >= before.0 + 1.0);
    assert!(shown(&cache, MISS) >= before.1 + 1.0);
    assert_eq!(shown(&cache, "ouroblob_cache_bytes"), 202.0);
}

#[test]
fn test_a_change_of_a_key_counts_for_all_its_partitions() {
    let (cache, _listening) = cache(10_000);
    let keys = ["a", "a\0p", "a\0q", "a0", "ab\0p", "b"];
    let fill = || keys.iter().for_each(|key| _ = read(&cache, key, Some(1)));
    let left = || keys.map(|key| cache.lock().get(key).is_some());
    fill();
    assert_eq!(left(), [true; 6]);
    cache.note_changed("a", Some(1));
    assert_eq!(left(), [true; 6], "they know that one");
    cache.note_changed("a", Some(2));
    assert_eq!(left(), [false, false, false, true, true, true]);

    // A write with one partition can be one of the same record as that with another one
    fill();
    let read = cache.begin("a\0q", true);
    cache.begin("a\0p", false).end(Outcome::Is(&record("a\0p", 3)));
    read.end(Outcome::Is(&record("a\0q", 1)));
    // Nobody knows which of the two is newer
    assert_eq!(left(), [false, false, false, true, true, true]);
}
