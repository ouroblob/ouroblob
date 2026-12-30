use super::*;

#[test]
fn test_a_buffer_starts_at_a_page_and_has_room() {
    for len in [1, 4096, 100_000, 1 << 20] {
        let buf = buffer(len);
        assert_eq!(buf.len(), start_of(&buf));
        assert!(buf.as_ptr().addr().wrapping_add(buf.len()).is_multiple_of(PAGE));
        assert!(buf.capacity() - buf.len() >= len);
    }
}

#[compio::test]
async fn test_a_file_opens_also_if_its_file_system_has_only_the_cache() {
    // Linux doesn't open these past the cache
    let dir = Directory::open("/proc/self").await.expect("it is there");
    let file = open(&dir, "status", OpenOptions::new().read(true)).await.expect("opens it");
    assert!(file.metadata().await.expect("has some").is_file());
    let missing = open(&dir, "missing", OpenOptions::new().read(true)).await.expect_err("it isn't there");
    assert!(missing.is_not_found());
}
