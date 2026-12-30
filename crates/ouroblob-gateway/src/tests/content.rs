use super::*;

// The example of an upload in chunks in the documentation of S3
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const SEED: &str = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9";

fn signer() -> ChunkSigner {
    ChunkSigner::new(Signer::new(SECRET, "20130524T000000Z", "us-east-1"), SEED)
}

#[test]
fn test_each_chunk_covers_the_one_before() {
    let hash = |length| Sha256::new_with_prefix(vec![b'a'; length]);
    let mut signer = signer();
    let signatures = [
        (65536, "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"),
        (1024, "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"),
        (0, "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"),
    ];
    for (length, signature) in signatures {
        assert!(signer.verify_chunk(hash(length), signature), "{length}");
    }
    let (length, signature) = signatures[1];
    assert!(!self::signer().verify_chunk(hash(length), signature));
}

#[test]
fn test_what_the_header_can_say() {
    let parse = |text| Content::parse(text, signer());
    assert!(matches!(parse("UNSIGNED-PAYLOAD"), Ok(Content::Unsigned)));
    let unsigned = parse("STREAMING-UNSIGNED-PAYLOAD-TRAILER");
    assert!(matches!(unsigned, Ok(Content::Chunks { signer: None, trailers: true })));
    let signed = parse("STREAMING-AWS4-HMAC-SHA256-PAYLOAD");
    assert!(matches!(signed, Ok(Content::Chunks { signer: Some(_), trailers: false })));
    let hash = parse(SEED).expect("a hash");
    assert!(matches!(hash, Content::Hash(hash) if hash[0] == 0x4f));
    parse("STREAMING").expect_err("nobody knows it");
}
