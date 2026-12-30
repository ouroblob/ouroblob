use super::*;

#[test]
fn test_a_page_has_the_text_format_of_prometheus() {
    let mut page = Page::default();
    page.counter("a_total", "All of them.", [("kind=\"x\"", 3), ("", 4)]);
    page.gauge("b", "One.", [(Page::label("dir", "a\"b\\c\nd"), 0.5)]);
    let text = "# HELP a_total All of them.\n# TYPE a_total counter\na_total{kind=\"x\"} 3\na_total 4\n\
                # HELP b One.\n# TYPE b gauge\nb{dir=\"a\\\"b\\\\c\\nd\"} 0.5\n";
    assert_eq!(page.into_text(), text);
}

#[test]
fn test_a_histogram_counts_all_up_to_each_bound() {
    let calls = Calls::new();
    for micros in [0, 100, 101, 1000, 40_000_000] {
        calls.took.add(Duration::from_micros(micros));
    }
    calls.failed.add(2);
    let mut page = Page::default();
    page.calls("x", "Calls.", &[("read", &calls)]);
    let text = page.into_text();
    for line in [
        "x_total{kind=\"read\",result=\"done\"} 0",
        "x_total{kind=\"read\",result=\"failed\"} 2",
        "x_seconds_bucket{kind=\"read\",le=\"0.0001\"} 2",
        "x_seconds_bucket{kind=\"read\",le=\"0.00025\"} 3",
        "x_seconds_bucket{kind=\"read\",le=\"0.001\"} 4",
        "x_seconds_bucket{kind=\"read\",le=\"30\"} 4",
        "x_seconds_bucket{kind=\"read\",le=\"+Inf\"} 5",
        "x_seconds_sum{kind=\"read\"} 40.001201",
        "x_seconds_count{kind=\"read\"} 5",
    ] {
        assert!(text.lines().any(|found| found == line), "{line} is not in\n{text}");
    }
}

#[test]
fn test_a_call_counts_with_its_end() {
    let calls = Calls::new();
    calls.add(Instant::now(), Verdict::Done);
    calls.add(Instant::now(), Verdict::Refused);
    calls.add(Instant::now(), Verdict::Refused);
    assert_eq!((calls.done.get(), calls.refused.get(), calls.failed.get()), (1, 2, 0));
    let count: u64 = calls.took.buckets.iter().map(Counter::get).sum();
    assert_eq!(count, 3);
}
