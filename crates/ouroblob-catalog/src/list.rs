use ouroblob_meta::Meta;
use ouroblob_meta::Records;

use crate::Error;
use crate::ObjectPage;
use crate::RecordCatalog;
use crate::bucket::BucketRef;
use crate::encoding::decode_object;
use crate::key;
use crate::record_catalog::PAGE;

/// How many to read at once with a delimiter. Most of them may be in one common
/// prefix, and then they are of no use.
const DELIMITER_PAGE: usize = 100;

impl<S: Meta + Records> RecordCatalog<S> {
    pub(crate) async fn object_list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<ObjectPage, Error> {
        let list = async |bucket: BucketRef<'_>| {
            let page = self.object_list_in(bucket, prefix, delimiter, start_after, limit).await?;
            let is_empty = page.objects.is_empty() && page.prefixes.is_empty();
            Ok((!is_empty).then_some(page))
        };
        Ok(self.bucket_search(bucket, list).await?.unwrap_or_default())
    }

    async fn object_list_in(
        &self,
        bucket: BucketRef<'_>,
        prefix: &str,
        delimiter: &str,
        start_after: &str,
        limit: usize,
    ) -> Result<ObjectPage, Error> {
        let objects = key::objects(bucket.id);
        let key = |name: &str| format!("{objects}{}", key::encode_name(name));
        // The part of the name up to the first delimiter after the prefix
        let common = |name: &str| {
            let rest = name.strip_prefix(prefix).filter(|_| !delimiter.is_empty())?;
            let end = prefix.len() + rest.find(delimiter)? + delimiter.len();
            Some(name[..end].to_owned())
        };
        let end = key::after(&key(prefix));
        // Everything before it is listed, or not asked for
        let mut start = key(prefix);
        if common(start_after).is_some_and(|common| common == start_after) {
            start = start.max(key::after(&key(start_after)));
        } else if !start_after.is_empty() {
            start = start.max(key(start_after) + "\0");
        }

        let mut page = ObjectPage::default();
        if limit == 0 {
            return Ok(page);
        }
        let mut last = String::new();
        loop {
            let left = limit - page.objects.len() - page.prefixes.len();
            let most = if delimiter.is_empty() { PAGE } else { DELIMITER_PAGE };
            // One more, to know whether there is more
            let size = left.saturating_add(1).min(most);
            let records = self.store.record_scan(&start, &end, size).await?;
            let is_last = records.len() < size;
            for record in records {
                if record.key < start {
                    // It is in the common prefix that was just listed
                    continue;
                }
                if page.objects.len() + page.prefixes.len() == limit {
                    page.next = Some(last);
                    return Ok(page);
                }
                let name = key::decode_name(&record.key[objects.len()..]);
                if let Some(common) = common(&name) {
                    start = key::after(&key(&common));
                    last.clone_from(&common);
                    page.prefixes.push(common);
                } else {
                    start = format!("{}\0", record.key);
                    last.clone_from(&name);
                    page.objects.push((name, decode_object(&record.key, &record.value)?));
                }
            }
            if is_last {
                return Ok(page);
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/list.rs"]
pub(crate) mod tests;
