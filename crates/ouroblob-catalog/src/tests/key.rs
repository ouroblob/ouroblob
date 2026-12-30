use super::*;

const BUCKET: Uuid = Uuid::from_u128(5);

/// Returns numbers that look random, but are the same in each run.
fn numbers() -> impl Iterator<Item = usize> {
    let mut state = 1_u64;
    std::iter::repeat_with(move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state >> 40).expect("it has 24 bits")
    })
}

/// Returns names of up to 5 characters, most of them close to those that are
/// written in another way.
fn names(count: usize) -> Vec<String> {
    const CHARS: [char; 14] =
        ['.', '/', '-', '0', ':', ';', 'a', '\0', '\u{1}', '\u{2}', '\u{3}', 'é', '\u{ffff}', char::MAX];
    let mut numbers = numbers();
    let mut next = |end| numbers.next().expect("there is no end") % end;
    (0..count).map(|_| (0..=next(5)).map(|_| CHARS[next(CHARS.len())]).collect()).collect()
}

#[test]
fn test_keys() {
    let id = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
    let object = object(BUCKET, "x/y.z:").expect("good names");
    assert_eq!(object, "object:00000000-0000-0000-0000-000000000005:x.\u{2}y.\u{1}z:");
    assert_eq!(bucket("a.b").expect("a good name"), "bucket:a.b");
    assert_eq!(
        upload(&object, id),
        "upload:00000000-0000-0000-0000-000000000005:x.\u{2}y.\u{1}z::01234567-89ab-cdef-0123-456789abcdef"
    );
    assert_eq!(part(id, 7).expect("a good number"), "part:01234567-89ab-cdef-0123-456789abcdef:00007");
}

#[test]
fn test_keys_have_the_order_of_the_names_and_no_slash() {
    let mut names = names(20_000);
    names.sort();
    names.dedup();
    let keys: Vec<_> = names.iter().map(|name| object(BUCKET, name).expect("a good name")).collect();
    assert!(keys.is_sorted_by(|a, b| a < b));
    assert!(keys.iter().all(|key| !key.contains('/')));
    for (name, key) in names.iter().zip(&keys) {
        assert_eq!(parse_object(key), Some((BUCKET, name.clone())));
    }
}

#[test]
fn test_a_prefix_ends_right_after_all_that_starts_with_it() {
    let names = names(500);
    for prefix in &names[..100] {
        let (start, end) = (encode_name(prefix), after(&(objects(BUCKET) + &encode_name(prefix))));
        for name in &names {
            let key = object(BUCKET, name).expect("a good name");
            let in_range = *key >= *(objects(BUCKET) + &start) && key < end;
            assert_eq!(in_range, name.starts_with(prefix), "{prefix:?} {name:?}");
        }
    }
    assert_eq!(after("a\u{d7ff}"), "a\u{e000}", "there is nothing in between");
    assert_eq!(after("a\u{10ffff}\u{10ffff}"), "b");
}

#[test]
fn test_names_of_buckets_follow_the_rules() {
    let long = "a".repeat(64);
    for name in ["abc", "a.b", "0-9", "1.2.3", &long[1..]] {
        assert!(bucket(name).is_ok(), "{name}");
    }
    for name in
        ["", "ab", &long, "Abc", "a_b", "a:b", "a/b", "-ab", "ab-", ".ab", "ab.", "a..b", "1.2.3.4", "abé"]
    {
        assert!(matches!(bucket(name), Err(Error::InvalidBucketName { .. })), "{name}");
    }
}

#[test]
fn test_names_of_objects_and_numbers_of_parts_have_limits() {
    assert!(object(BUCKET, &"/".repeat(1024)).is_ok());
    for (name, bytes) in [(String::new(), 0), ("é".repeat(513), 1026)] {
        let result = object(BUCKET, &name);
        assert!(matches!(result, Err(Error::InvalidObjectName { length }) if length == bytes), "{result:?}");
    }
    let id = Uuid::from_u128(1);
    assert!([1, 10_000].iter().all(|number| part(id, *number).is_ok()));
    assert!([0, 10_001].iter().all(|number| part(id, *number).is_err()));
}

#[test]
fn test_the_key_of_an_upload_is_read_whatever_is_in_its_name() {
    for name in names(1000).into_iter().chain([format!("a:{}", Uuid::from_u128(1))]) {
        let id = Uuid::from_u128(2);
        let key = upload(&object(BUCKET, &name).expect("a good name"), id);
        assert_eq!(parse_upload(BUCKET, &key), Some((name, id)));
    }
}
