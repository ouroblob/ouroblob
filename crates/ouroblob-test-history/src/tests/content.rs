use std::collections::HashSet;

use super::*;

#[test]
fn test_all_kinds_of_content() {
    let contents: Vec<_> = (0..1000).map(|version| Content::of(version, 5 << 20)).collect();
    assert!(contents.iter().any(|content| content.size > CHUNK && content.first_part.is_none()));
    assert!(
        contents
            .iter()
            .filter_map(|content| Some((content.first_part?, content.size)))
            .all(|(first, size)| first >= 5 << 20 && first < size)
    );
    assert!(contents.iter().any(|content| content.first_part.is_some()));
    let starts: HashSet<_> = contents.iter().map(|content| content.bytes(0..8)).collect();
    assert_eq!(starts.len(), 1000);
}

#[test]
fn test_a_range_has_the_same_bytes_as_the_whole() {
    let content = Content { version: 5, size: 50, first_part: None };
    let all = content.bytes(0..50);
    assert_eq!(all.len(), 50);
    for start in 0..50 {
        for end in start..=50 {
            assert_eq!(content.bytes(start..end), all[start as usize..end as usize]);
        }
    }
}
