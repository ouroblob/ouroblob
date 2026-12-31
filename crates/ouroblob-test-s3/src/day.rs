//! Clients that keep many objects for long, and know what must be in each of them.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;
use std::time::Instant;

use compio::time::sleep;
use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream;
use md5::Digest;
use md5::Md5;
use ouroblob_test_history::Content;

use crate::PASSING;
use crate::S3Clients;
use crate::clients::ORIGIN;
use crate::clients::encode;
use crate::clients::hex;

/// What is larger is uploaded in parts of this size, and read in pieces of it.
const PART: u64 = 8 << 20;
/// How long a gateway that is cut off may remember what has changed since.
const STALENESS: Duration = Duration::from_secs(12);
/// How often to try to send a part.
const ATTEMPTS: usize = 5;
/// How many objects a client reads at the same time at the end.
const READS: usize = 2;
/// How long after a change without an answer nothing of it can still go on.
const LEFTOVER: Duration = Duration::from_secs(120);
/// How old an object gets at most that is deleted after a day.
const PASSING_AGE: Duration = Duration::from_secs(20 * 60 * 60);
/// The most bytes of a new object when enough was written for now.
const LITTLE: u64 = 4 << 10;

/// How much the clients do.
#[derive(Clone, Copy, Debug)]
pub struct DayOptions {
    /// How many there are.
    pub clients: usize,
    /// How many bytes all of them together keep, about.
    pub keep: u64,
    /// How many bytes to write in a second, about. Space that is free again is only given back
    /// after a day, so the disks have to take all of it.
    pub rate: u64,
    /// The most bytes of an object.
    pub largest: u64,
    /// How long a client waits at most before its next request.
    pub pause: Duration,
    /// How long something may stay unreadable at the end.
    pub patience: Duration,
}

/// What the clients have done, and what they have found.
#[derive(Clone, Copy, Debug, Default)]
pub struct DayNumbers {
    /// How many objects were written, those that were copied too.
    pub written: u64,
    /// How many of these have parts.
    pub uploads: u64,
    /// How many of them were copied.
    pub copies: u64,
    /// How many were read and had the right content.
    pub reads: u64,
    /// How often the tags of an object were right.
    pub tags: u64,
    /// How many lists were right.
    pub lists: u64,
    /// How many were deleted.
    pub deleted: u64,
    /// How many requests had no answer, or one that says that something has failed.
    pub failed: u64,
    /// How many answers were wrong. One is too many.
    pub wrong: u64,
    /// How many bytes were sent or copied for new objects.
    pub bytes_written: u64,
    /// How many objects are there now.
    pub objects: u64,
    /// How many bytes these have.
    pub bytes: u64,
}

impl fmt::Display for DayNumbers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} objects written ({} in parts, {} copied), {} deleted, {} reads, {} tags and {} lists checked, {} \
             wrong answers, {} requests failed, {} objects with {} MiB kept",
            self.written,
            self.uploads,
            self.copies,
            self.deleted,
            self.reads,
            self.tags,
            self.lists,
            self.wrong,
            self.failed,
            self.objects,
            self.bytes >> 20
        )
    }
}

/// Clients that write, copy, read, list and delete objects. Each has objects of its own, so it
/// knows at any time what must be there.
#[derive(Debug)]
pub struct Day<'a> {
    s3: &'a S3Clients,
    options: DayOptions,
    clients: Vec<RefCell<Kept>>,
    versions: Cell<u64>,
    numbers: Cell<DayNumbers>,
    wrong: RefCell<Vec<String>>,
    start: Instant,
}

/// What a client knows.
#[derive(Debug, Default)]
struct Kept {
    prefix: String,
    objects: BTreeMap<String, Object>,
    /// Those of which nobody knows whether the last change was done, or will be. They are left
    /// alone from then on.
    unsure: BTreeSet<String>,
    /// Those of them that are still to be deleted, to have their space back.
    leftovers: VecDeque<(String, Instant)>,
    names: u64,
}

#[derive(Clone, Copy, Debug)]
struct Object {
    content: Content,
    written: Instant,
    /// When it was written, or got other tags.
    changed: Instant,
    tags: Tags,
}

/// Which tags an object has.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Tags {
    /// Those that it was written with. A copy keeps them.
    Written,
    /// One with this value, which has replaced them.
    Replaced(u64),
    /// Nobody knows, as the last change had no answer.
    Unsure,
}

/// Returns the tags that an object is written with, as in the header of a request.
fn tags(content: Content) -> String {
    let version = content.version;
    if is_passing(content) {
        format!("version={version}&{}={}", PASSING.0, PASSING.1)
    } else {
        format!("version={version}")
    }
}

/// Returns whether an object with these tags is deleted after a day.
fn is_passing(content: Content) -> bool {
    content.version.is_multiple_of(8)
}

/// What has become of a change.
enum Change {
    Done,
    /// It never happens.
    NotDone,
    Unknown,
}

impl<'a> Day<'a> {
    /// The names of all objects start with `prefix`, which nobody else may use.
    pub fn new(s3: &'a S3Clients, options: DayOptions, prefix: &str) -> Self {
        let client = |number| Kept { prefix: format!("{prefix}{number}/"), ..Kept::default() };
        let clients = (0..options.clients).map(client).map(RefCell::new).collect();
        let (versions, numbers, wrong) = Default::default();
        Self { s3, options, clients, versions, numbers, wrong, start: Instant::now() }
    }

    /// Returns what was done until now.
    pub fn numbers(&self) -> DayNumbers {
        let mut numbers = self.numbers.get();
        for client in &self.clients {
            let objects = &client.borrow().objects;
            numbers.objects += objects.len() as u64;
            numbers.bytes += objects.values().map(|object| object.content.size).sum::<u64>();
        }
        numbers
    }

    /// Returns the first wrong answers.
    pub fn wrong(&self) -> Vec<String> {
        self.wrong.borrow().clone()
    }

    fn count(&self, change: impl FnOnce(&mut DayNumbers)) {
        let mut numbers = self.numbers.get();
        change(&mut numbers);
        self.numbers.set(numbers);
    }

    fn note_wrong(&self, what: String) {
        eprintln!("WRONG: {what}");
        self.count(|numbers| numbers.wrong += 1);
        let mut wrong = self.wrong.borrow_mut();
        if wrong.len() < 100 {
            wrong.push(what);
        }
    }

    fn below(&self, limit: u64) -> u64 {
        self.s3.random.borrow_mut().u64(..limit)
    }

    /// Tells whether enough was written for now.
    fn is_ahead(&self) -> bool {
        self.numbers.get().bytes_written as f64
            > self.options.rate as f64 * self.start.elapsed().as_secs_f64()
    }

    fn any_gateway(&self) -> usize {
        self.below(self.s3.gateways.borrow().len() as u64) as usize
    }

    /// Lets the clients work for so long. A wrong answer doesn't stop them.
    pub async fn work(&self, time: Duration) {
        let end = Instant::now() + time;
        join_all(self.clients.iter().map(|client| async move {
            while Instant::now() < end {
                self.give_up(client, PASSING_AGE);
                sleep(self.options.pause.mul_f64(self.below(1000) as f64 / 1000.0)).await;
                let bytes: u64 = client.borrow().objects.values().map(|object| object.content.size).sum();
                let is_full = bytes > self.options.keep / self.options.clients as u64;
                match self.below(100) {
                    // More is deleted than written, until there is room again
                    0..45 if is_full => self.delete(client).await,
                    0..35 => self.write(client).await,
                    35..45 => self.copy(client).await,
                    45..80 => {
                        // One that hasn't changed for a moment
                        let chosen = self.choose(client, STALENESS);
                        if let Some((name, object)) = chosen {
                            self.read(&name, object.content).await;
                            if self.below(3) == 0 {
                                self.read_tags(&name, object).await;
                            }
                        }
                    }
                    80..92 => self.delete(client).await,
                    92..95 => self.tag(client).await,
                    _ => _ = self.list(client).await,
                }
                // Nobody asks for them here
                self.s3.versions.borrow_mut().clear();
            }
        }))
        .await;
    }

    /// Reads everything that must be there to its end, and lists it. Whatever fails is tried
    /// again for as long as the options say. It is a wrong answer if that is too short.
    pub async fn check_all(&self) {
        // Until no gateway remembers anything old
        sleep(STALENESS).await;
        join_all(self.clients.iter().map(|client| async move {
            self.give_up(client, PASSING_AGE);
            let objects = client.borrow().objects.clone();
            let checks = objects.iter().map(|(name, object)| async move {
                let end = Instant::now() + self.options.patience;
                while !self.read(name, object.content).await || !self.read_tags(name, *object).await {
                    if Instant::now() >= end {
                        return self.note_wrong(format!("{name} can't be read at the end"));
                    }
                    sleep(Duration::from_secs(1)).await;
                }
            });
            stream::iter(checks).buffer_unordered(READS).collect::<()>().await;
            let end = Instant::now() + self.options.patience;
            while !self.list(client).await {
                if Instant::now() >= end {
                    return self.note_wrong("the objects can't be listed at the end".to_owned());
                }
                sleep(Duration::from_secs(1)).await;
            }
        }))
        .await;
    }

    /// Returns all objects that are deleted after a day. They must be gone from now on.
    pub fn end_passing(&self) -> Vec<String> {
        self.clients.iter().flat_map(|client| self.give_up(client, Duration::ZERO)).collect()
    }

    /// Forgets the objects of a client that are deleted after a day and have this age, and
    /// returns them.
    fn give_up(&self, client: &RefCell<Kept>, age: Duration) -> Vec<String> {
        let mut client = client.borrow_mut();
        let Kept { objects, unsure, .. } = &mut *client;
        let is_old = |object: &Object| is_passing(object.content) && object.written.elapsed() >= age;
        // Those with other tags stay
        let old = objects.extract_if(.., |_, object| {
            self.s3.has_tags && is_old(object) && !matches!(object.tags, Tags::Replaced(_))
        });
        let (old, others): (Vec<_>, Vec<_>) = old.partition(|(_, object)| object.tags == Tags::Written);
        unsure.extend(others.into_iter().map(|(name, _)| name));
        let old: Vec<_> = old.into_iter().map(|(name, _)| name).collect();
        if age > Duration::ZERO {
            unsure.extend(old.iter().cloned());
        }
        old
    }

    /// Returns any object of a client that hasn't changed for so long.
    fn choose(&self, client: &RefCell<Kept>, age: Duration) -> Option<(String, Object)> {
        let client = client.borrow();
        let index = self.below(client.objects.len().max(1) as u64) as usize;
        let (name, object) = client.objects.iter().nth(index)?;
        (object.changed.elapsed() >= age).then(|| (name.clone(), *object))
    }

    /// Returns a name: mostly a new one, and else that of an object that is replaced.
    fn name(&self, client: &RefCell<Kept>) -> String {
        if self.below(5) == 0
            && let Some((name, object)) = self.choose(client, Duration::ZERO)
            // Or the new one could still get tags that were for the old one
            && object.tags != Tags::Unsure
        {
            return name;
        }
        let mut client = client.borrow_mut();
        client.names += 1;
        // With what has to be encoded
        format!("{}{} ü+&", client.prefix, client.names)
    }

    /// Notes what has become of an object that was written.
    fn note(&self, client: &RefCell<Kept>, name: String, content: Content, tags: Tags, change: Change) {
        let mut client = client.borrow_mut();
        match change {
            Change::Done => {
                let now = Instant::now();
                client.objects.insert(name, Object { content, written: now, changed: now, tags });
            }
            Change::NotDone => {}
            Change::Unknown => {
                client.objects.remove(&name);
                client.unsure.insert(name.clone());
                client.leftovers.push_back((name, Instant::now()));
            }
        }
    }

    /// Tells what has become of a change by its answer.
    fn change(&self, what: &str, response: Option<crate::Response>) -> Change {
        let Some(response) = response else {
            self.count(|numbers| numbers.failed += 1);
            return Change::Unknown;
        };
        // Some errors come after the status was sent
        let code = response.texts("Code").concat();
        match (response.status, code.as_str()) {
            (200 | 204, "") => Change::Done,
            (409 | 500.., _) | (200, _) | (404, "NoSuchUpload") => {
                self.count(|numbers| numbers.failed += 1);
                Change::Unknown
            }
            (status, code) => {
                self.note_wrong(format!("{what}: {status} {code}"));
                Change::Unknown
            }
        }
    }

    async fn write(&self, client: &RefCell<Kept>) {
        let name = self.name(client);
        self.versions.update(|version| version + 1);
        // Most are small, as anywhere
        let largest = match self.below(100) {
            _ if self.is_ahead() => LITTLE,
            0..70 => 64 << 10,
            70..90 => 4 << 20,
            90..99 => 32 << 20,
            _ => self.options.largest,
        };
        let size = 8 + self.below(largest.min(self.options.largest));
        let content = Content { version: self.versions.get(), size, first_part: None };
        self.count(|numbers| numbers.bytes_written += size);
        let gateway = self.any_gateway();
        let tags = if self.s3.has_tags { vec![("x-amz-tagging", tags(content))] } else { Vec::new() };
        let change = if size <= PART {
            let response = self.s3.send(gateway, "PUT", &name, &[], &tags, content.bytes(0..size)).await;
            self.change(&format!("PUT {name}"), response)
        } else {
            self.count(|numbers| numbers.uploads += 1);
            self.upload(gateway, &name, content, &tags).await
        };
        if let Change::Done = change {
            self.count(|numbers| numbers.written += 1);
        }
        self.note(client, name, content, Tags::Written, change);
    }

    async fn upload(&self, gateway: usize, name: &str, content: Content, tags: &[(&str, String)]) -> Change {
        let begun = self.s3.send(gateway, "POST", name, &[("uploads", "")], tags, Vec::new()).await;
        let id = begun.and_then(|begun| begun.texts("UploadId").pop());
        let Some(id) = id else {
            self.count(|numbers| numbers.failed += 1);
            return Change::NotDone;
        };
        let mut parts = String::new();
        for number in 1..=content.size.div_ceil(PART) {
            let start = (number - 1) * PART;
            let data = content.bytes(start..content.size.min(start + PART));
            let etag = hex(Md5::digest(&data));
            let text = number.to_string();
            let query = [("partNumber", text.as_str()), ("uploadId", id.as_str())];
            let mut is_there = false;
            for _ in 0..ATTEMPTS {
                let sent = self.s3.send(self.any_gateway(), "PUT", name, &query, &[], data.clone()).await;
                is_there = sent.is_some_and(|sent| sent.status == 200);
                if is_there {
                    break;
                }
                self.count(|numbers| numbers.failed += 1);
                sleep(Duration::from_secs(1)).await;
            }
            // Some give up by themselves
            if !is_there || self.below(500) == 0 {
                self.s3.send(gateway, "DELETE", name, &[("uploadId", &id)], &[], Vec::new()).await;
                return Change::NotDone;
            }
            parts += &format!("<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>");
        }
        let body = format!("<CompleteMultipartUpload>{parts}</CompleteMultipartUpload>").into_bytes();
        let response = self.s3.send(gateway, "POST", name, &[("uploadId", &id)], &[], body).await;
        self.change(&format!("complete {name}"), response)
    }

    async fn copy(&self, client: &RefCell<Kept>) {
        let Some((from, Object { content, tags, .. })) = self.choose(client, STALENESS) else { return };
        let to = self.name(client);
        if from == to || (self.is_ahead() && content.size > LITTLE) {
            return;
        }
        self.count(|numbers| numbers.bytes_written += content.size);
        let source = encode(&format!("/{}/{from}", self.s3.bucket), "-_.~/");
        let source = [("x-amz-copy-source", source)];
        let response = self.s3.send(self.any_gateway(), "PUT", &to, &[], &source, Vec::new()).await;
        let change = self.change(&format!("copy {from} to {to}"), response);
        if let Change::Done = change {
            self.count(|numbers| {
                numbers.written += 1;
                numbers.copies += 1;
            });
        }
        self.note(client, to, content, tags, change);
    }

    /// Replaces the tags of an object. It stays the same otherwise.
    async fn tag(&self, client: &RefCell<Kept>) {
        let chosen = self.choose(client, Duration::ZERO);
        let chosen = chosen.filter(|(_, object)| self.s3.has_tags && object.tags != Tags::Unsure);
        let Some((name, object)) = chosen else { return };
        let value = self.below(1 << 32);
        let response = self.s3.tag(self.any_gateway(), &name, "replaced", &value.to_string()).await;
        let tags = match self.change(&format!("tags of {name}"), response) {
            Change::Done => Tags::Replaced(value),
            _ => Tags::Unsure,
        };
        client.borrow_mut().objects.insert(name, Object { changed: Instant::now(), tags, ..object });
    }

    /// Reads the tags of an object, and compares them. Returns false if something has failed.
    async fn read_tags(&self, name: &str, object: Object) -> bool {
        let expected = match object.tags {
            Tags::Written => tags(object.content),
            Tags::Replaced(value) => format!("replaced={value}"),
            Tags::Unsure => return true,
        };
        if !self.s3.has_tags {
            return true;
        }
        let query = [("tagging", "")];
        let response = self.s3.send(self.any_gateway(), "GET", name, &query, &[], Vec::new()).await;
        let Some(response) = response.filter(|response| response.status < 500) else {
            self.count(|numbers| numbers.failed += 1);
            return false;
        };
        let found = response.query_of_tags();
        if response.status == 200 && found == expected {
            self.count(|numbers| numbers.tags += 1);
        } else {
            let (status, code) = (response.status, response.texts("Code").concat());
            self.note_wrong(format!("tags of {name}: {status} {code} {found}, not {expected}"));
        }
        true
    }

    async fn delete(&self, client: &RefCell<Kept>) {
        let leftover = client.borrow_mut().leftovers.pop_front_if(|(_, since)| since.elapsed() >= LEFTOVER);
        if let Some((name, _)) = leftover {
            let sent = self.s3.send(self.any_gateway(), "DELETE", &name, &[], &[], Vec::new()).await;
            if !sent.is_some_and(|sent| sent.status == 204) {
                client.borrow_mut().leftovers.push_back((name, Instant::now()));
            }
            return;
        }
        let Some((name, object)) = self.choose(client, Duration::ZERO) else { return };
        let response = self.s3.send(self.any_gateway(), "DELETE", &name, &[], &[], Vec::new()).await;
        let change = self.change(&format!("DELETE {name}"), response);
        if let Change::Done = change {
            self.count(|numbers| numbers.deleted += 1);
            client.borrow_mut().objects.remove(&name);
        } else {
            self.note(client, name, object.content, object.tags, Change::Unknown);
        }
    }

    /// Reads all of an object, and compares every byte. Returns false if something has failed.
    async fn read(&self, name: &str, content: Content) -> bool {
        let gateway = self.any_gateway();
        for start in (0..content.size).step_by(PART as usize) {
            let end = content.size.min(start + PART);
            let has_range = content.size > PART;
            // As a page of another origin asks for it
            let mut headers = vec![("origin", ORIGIN.to_owned())];
            if has_range {
                headers.push(("range", format!("bytes={start}-{}", end - 1)));
            }
            let Some(response) = self.s3.send(gateway, "GET", name, &[], &headers, Vec::new()).await else {
                self.count(|numbers| numbers.failed += 1);
                return false;
            };
            match response.status {
                200 if !has_range => {}
                206 if has_range => {}
                500.. => {
                    self.count(|numbers| numbers.failed += 1);
                    return false;
                }
                status => {
                    let code = response.texts("Code").concat();
                    self.note_wrong(format!("GET {name}, {start} to {end}: {status} {code}"));
                    return true;
                }
            }
            if self.s3.has_tags && response.header("access-control-allow-origin") != Some(ORIGIN) {
                self.note_wrong(format!("GET {name}: no page of {ORIGIN} may read it"));
                return true;
            }
            if response.body != content.bytes(start..end) {
                let length = response.body.len();
                self.note_wrong(format!(
                    "GET {name}, {start} to {end}: the {length} bytes aren't those of {content:?}"
                ));
                return true;
            }
        }
        self.count(|numbers| numbers.reads += 1);
        true
    }

    /// Lists all objects of a client. Returns false if something has failed.
    async fn list(&self, client: &RefCell<Kept>) -> bool {
        let prefix = client.borrow().prefix.clone();
        let (gateway, mut found, mut token) = (self.any_gateway(), BTreeSet::new(), None::<String>);
        loop {
            let mut query = vec![("encoding-type", "url"), ("list-type", "2"), ("prefix", prefix.as_str())];
            query.extend(token.as_deref().map(|token| ("continuation-token", token)));
            let response = self.s3.send(gateway, "GET", "", &query, &[], Vec::new()).await;
            let Some(response) = response.filter(|response| response.status < 500) else {
                self.count(|numbers| numbers.failed += 1);
                return false;
            };
            if response.status != 200 {
                self.note_wrong(format!("list {prefix}: {}", response.status));
                return true;
            }
            found.extend(response.texts("Key"));
            token = response.texts("NextContinuationToken").pop();
            if token.is_none() {
                break;
            }
        }
        // The names as they come in the answer
        let client = client.borrow();
        let names = |name: &String| encode(name, "-_.~/*");
        let there: BTreeSet<_> = client.objects.keys().map(names).collect();
        let unsure: BTreeSet<_> = client.unsure.iter().map(names).collect();
        let lost: Vec<_> = there.difference(&found).take(5).collect();
        let more: Vec<_> = found.difference(&there).filter(|name| !unsure.contains(*name)).take(5).collect();
        if lost.is_empty() && more.is_empty() {
            self.count(|numbers| numbers.lists += 1);
        } else {
            self.note_wrong(format!("list {prefix}: {lost:?} are not in it, and {more:?} were deleted"));
        }
        true
    }
}
