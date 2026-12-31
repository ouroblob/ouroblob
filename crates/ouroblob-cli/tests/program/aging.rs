//! Makes what is in a real cluster older than it is, as no test can wait for a day.

use ouroblob_meta::OxiaMeta;
use ouroblob_meta::OxiaOptions;
use ouroblob_meta::Records;
use ouroblob_meta::now_ms;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

/// Connects to the Oxia of the tests.
pub async fn connect() -> OxiaMeta {
    let address = ouroblob_test_oxia::address();
    let options = OxiaOptions { namespace: "default".to_owned(), ..OxiaOptions::new(address) };
    OxiaMeta::connect(options).await.expect("connects")
}

/// Changes the records of these kinds, `object` or `upload`, that have this text in them or in
/// their name: they were written three days ago then. Returns how many there were that weren't
/// old yet.
pub async fn make_old(meta: &OxiaMeta, kinds: &[&str], text: &str) -> usize {
    let mut count = 0;
    for kind in kinds {
        let (start, end) = (format!("{kind}:"), format!("{kind};"));
        for record in meta.record_scan(&start, &end, 100_000).await.expect("Oxia works") {
            let mut value = record.value.to_vec();
            let is_meant = value.windows(text.len()).any(|found| found == text.as_bytes());
            if !is_meant && !record.key.contains(text) {
                continue;
            }
            // The time in the format of Protocol Buffers: the second field after an id of 16
            // bytes, or the first one. It has six times seven bits in this century
            let field = if *kind == "object" { 18 } else { 0 };
            assert_eq!(value[field], if *kind == "object" { 0x10 } else { 0x08 }, "it isn't the time");
            let time = &mut value[field + 1..field + 7];
            let written = time.iter().rev().fold(0, |sum, byte| sum << 7 | u64::from(byte & 0x7f));
            assert!(written.abs_diff(now_ms()) < 30 * DAY_MS, "{written} isn't the time");
            if written + 2 * DAY_MS < now_ms() {
                continue;
            }
            let written = written - 3 * DAY_MS;
            for (index, byte) in time.iter_mut().enumerate() {
                *byte = (written >> (7 * index)) as u8 & 0x7f | if index < 5 { 0x80 } else { 0 };
            }
            // Somebody else may have changed it just now
            let put = meta.record_put(&record.key, value, Some(record.version)).await;
            count += usize::from(put.expect("Oxia works").is_some());
        }
    }
    count
}
