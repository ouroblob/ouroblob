use super::*;

#[test]
fn test_an_owner_is_read_back_from_its_text() {
    let name = "/".repeat(1024);
    let owners = [
        ChunkOwner::object("abc", "a:b/c.d").expect("good names"),
        ChunkOwner::object(&"b".repeat(63), &name).expect("good names"),
        ChunkOwner::part(Uuid::from_u128(1), 10_000).expect("a good number"),
    ];
    for owner in owners {
        assert!(owner.as_str().len() <= 4096);
        assert_eq!(owner.to_string().parse::<ChunkOwner>().expect("an owner"), owner);
    }
}

#[test]
fn test_other_text_is_no_owner() {
    let id = Uuid::from_u128(1);
    let (part, short) = (format!("part:{id}:0"), format!("part:{id}:1"));
    for text in
        ["", "abc", "bucket:abc", "object:abc", "object:abc:", "object:abc:a/b", "object:A:b", &part, &short]
    {
        let result = text.parse::<ChunkOwner>();
        assert!(matches!(&result, Err(Error::InvalidOwner(found)) if found == text), "{result:?}");
    }
}
