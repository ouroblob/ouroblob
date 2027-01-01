use super::*;

#[test]
fn test_an_owner_is_read_back_from_its_text() {
    let (id, name) = (Uuid::from_u128(1), "/".repeat(1024));
    let owners = [
        ChunkOwner::object(id, "a:b/c.d").expect("good names"),
        ChunkOwner::object(id, &name).expect("good names"),
        ChunkOwner::part(id, 10_000).expect("a good number"),
    ];
    for owner in owners {
        assert!(owner.as_str().len() <= 4096);
        assert_eq!(owner.to_string().parse::<ChunkOwner>().expect("an owner"), owner);
    }
}

#[test]
fn test_an_object_tells_its_bucket_and_a_part_does_not() {
    let id = Uuid::from_u128(1);
    assert_eq!(ChunkOwner::object(id, "a:b").expect("a good name").bucket(), Some(id));
    assert_eq!(ChunkOwner::part(id, 1).expect("a good number").bucket(), None);
}

#[test]
fn test_the_owner_of_a_value_tells_where_it_is() {
    let (namespace, one) = (Uuid::from_u128(1), vec![Uuid::from_u128(2)]);
    let two = vec![Uuid::from_u128(2), Uuid::from_u128(3)];
    for (pieces, partition, key, is_numbered) in [
        (&one, None, "a:b/c", false),
        (&two, Some(""), "", true),
        (&one, Some("5:\u{e9}"), ":x", true),
        (&two, None, "-", false),
    ] {
        let value = ValueOwner { namespace, pieces: pieces.clone(), partition, key, is_numbered };
        let owner = ChunkOwner::value(&value).expect("it is short");
        assert_eq!(owner.as_value(), Some(value));
        assert_eq!(owner.bucket(), None);
        assert_eq!(owner.to_string().parse::<ChunkOwner>().expect("an owner"), owner);
    }
    let long = "k".repeat(4096);
    let value = ValueOwner { namespace, pieces: one, partition: None, key: &long, is_numbered: false };
    assert!(matches!(ChunkOwner::value(&value), Err(Error::KeyTooLong { .. })));
}

#[test]
fn test_other_text_is_no_owner() {
    let id = Uuid::from_u128(1);
    let (part, short, object) = (format!("part:{id}:0"), format!("part:{id}:1"), format!("object:{id}:a/b"));
    for text in [
        "",
        "abc",
        "bucket:abc",
        "object:abc",
        "object:abc:",
        "object:abc:a/b",
        "object:A:b",
        "value:abc",
        &format!("value:{id}:{id}"),
        &format!("value:{id}::-:a"),
        &format!("value:{id}:{id},?:-:a"),
        &format!("value:{id}:{id}:9:abc"),
        &format!("value:{id}:{id}:1:\u{e9}"),
        &object,
        &part,
        &short,
    ] {
        let result = text.parse::<ChunkOwner>();
        assert!(matches!(&result, Err(Error::InvalidOwner(found)) if found == text), "{result:?}");
    }
}
