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
        &object,
        &part,
        &short,
    ] {
        let result = text.parse::<ChunkOwner>();
        assert!(matches!(&result, Err(Error::InvalidOwner(found)) if found == text), "{result:?}");
    }
}
