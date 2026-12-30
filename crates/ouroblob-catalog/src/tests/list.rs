//! Lists of objects against a simple model. `catalog_tests!` runs it on each
//! implementation.

use futures_util::future::join_all;

use crate::Catalog;
use crate::Condition;
use crate::NewObject;
use crate::catalog::tests::Store;
use crate::catalog::tests::new_bucket;

/// Returns numbers that look random, but are the same in each run.
pub(crate) fn numbers() -> impl FnMut(usize) -> usize {
    let mut state = 1_u64;
    move |end| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state >> 40).expect("it has 24 bits") % end
    }
}

/// What to list, and what of it is there.
struct Model<'a> {
    names: &'a [String],
    prefix: &'a str,
    delimiter: &'a str,
}

impl Model<'_> {
    /// Returns the common prefix that a name is in.
    fn common(&self, name: &str) -> Option<String> {
        let rest = name.strip_prefix(self.prefix).filter(|_| !self.delimiter.is_empty())?;
        let (in_common, _) = rest.split_once(self.delimiter)?;
        Some([self.prefix, in_common, self.delimiter].concat())
    }

    /// Returns the names and the common prefixes of a page, and where the next one
    /// starts.
    fn page(&self, start_after: &str, limit: usize) -> (Vec<String>, Vec<String>, Option<String>) {
        let mut found: Vec<_> = self
            .names
            .iter()
            .filter(|name| name.starts_with(self.prefix) && name.as_str() > start_after)
            .map(|name| self.common(name).map_or((name.clone(), false), |common| (common, true)))
            .filter(|found| *found != (start_after.to_owned(), true))
            .collect();
        found.sort();
        found.dedup();
        let has_more = limit > 0 && found.len() > limit;
        found.truncate(limit);
        let next = found.last().filter(|_| has_more).map(|(last, _)| last.clone());
        let (prefixes, objects): (Vec<_>, Vec<_>) = found.into_iter().partition(|(_, is_common)| *is_common);
        let names = |found: Vec<(String, bool)>| found.into_iter().map(|(name, _)| name).collect();
        (names(objects), names(prefixes), next)
    }
}

pub(crate) async fn test_lists_are_like_those_of_a_simple_model(store: &impl Store) {
    const CHARS: [char; 8] = ['.', '/', '-', '0', 'a', '\0', 'é', char::MAX];
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    let mut next = numbers();
    let mut text =
        |longest: usize| (0..next(longest + 1)).map(|_| CHARS[next(CHARS.len())]).collect::<String>();
    let mut names: Vec<_> = (0..300).map(|_| text(5)).filter(|name| !name.is_empty()).collect();
    // More than are read at once
    names.extend((0..250).map(|number| format!("a/{number}/a")));
    names.sort();
    names.dedup();
    let commit = |name| catalog.object_commit(&bucket, name, NewObject::default(), Condition::None);
    for replaced in join_all(names.iter().map(|name| commit(name))).await {
        assert_eq!(replaced.expect("writes it"), None);
    }

    let mut queries: Vec<_> = (0..150).map(|_| (text(2), text(2), text(3))).collect();
    let fixed =
        [("", "", ""), ("", "/", ""), ("a/", "/", ""), ("", "/", "a/"), ("", "/", "a/1"), ("x", "/", "")];
    queries.extend(fixed.map(|(a, b, c)| (a.to_owned(), b.to_owned(), c.to_owned())));
    for (number, (prefix, delimiter, start_after)) in queries.iter().enumerate() {
        let model = Model { names: &names, prefix, delimiter };
        let mut start_after = Some(start_after.clone());
        // The first few pages
        for _ in 0..4 {
            let Some(after) = start_after else { break };
            let limit = [0, 1, 3, 60, 1000][number % 5];
            let page =
                catalog.object_list(&bucket, prefix, delimiter, &after, limit).await.expect("lists them");
            let objects = page.objects.into_iter().map(|(name, _)| name).collect();
            let found = (objects, page.prefixes, page.next);
            assert_eq!(found, model.page(&after, limit), "{prefix:?} {delimiter:?} {after:?} {limit}");
            start_after = found.2;
        }
    }
}

pub(crate) async fn test_a_list_has_the_objects_of_its_bucket_only(store: &impl Store) {
    let catalog = store.join().await;
    let bucket = new_bucket(store, &catalog).await;
    // Their names start with that of the bucket
    let others = [format!("{bucket}-a"), format!("{bucket}.a"), format!("{bucket}0")];
    for bucket in others.iter().chain([&bucket]) {
        // That of the test is there already
        _ = catalog.bucket_create(bucket).await;
        let object = NewObject { etag: bucket.clone(), ..NewObject::default() };
        catalog.object_commit(bucket, "a", object, Condition::None).await.expect("writes it");
    }
    let page = catalog.object_list(&bucket, "", "", "", 10).await.expect("lists them");
    let etags: Vec<_> = page.objects.into_iter().map(|(_, object)| object.etag).collect();
    assert_eq!(etags, [bucket]);
}
