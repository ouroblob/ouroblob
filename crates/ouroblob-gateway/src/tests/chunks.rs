use super::*;
use crate::signature::Signer;

// The examples of uploads in chunks in the documentation of S3
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const TIME: &str = "20130524T000000Z";

fn signer(seed: &str) -> Option<ChunkSigner> {
    Some(ChunkSigner::new(Signer::new(SECRET, TIME, "us-east-1"), seed))
}

/// Decodes a body that comes in pieces of that size, and returns the data.
fn decode(chunks: &mut Chunks, body: &[u8], piece: usize) -> Result<Vec<u8>, Code> {
    let mut data = Vec::new();
    for piece in body.chunks(piece) {
        chunks.feed(Bytes::copy_from_slice(piece));
        while let Some(piece) = chunks.next().map_err(|error| error.code)? {
            data.extend_from_slice(&piece);
        }
    }
    Ok(data)
}

fn signed_body(signatures: [&str; 3], trailers: &str) -> Vec<u8> {
    let [first, second, last] = signatures;
    let (a, b) = ("a".repeat(65536), "a".repeat(1024));
    format!(
        "10000;chunk-signature={first}\r\n{a}\r\n400;chunk-signature={second}\r\n{b}\r\n\
         0;chunk-signature={last}\r\n{trailers}\r\n"
    )
    .into_bytes()
}

#[test]
fn test_signed_chunks() {
    let seed = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9";
    let signatures = [
        "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648",
        "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497",
        "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9",
    ];
    let mut body = signed_body(signatures, "");
    for piece in [1, 77, 1 << 20] {
        let mut chunks = Chunks::new(signer(seed), false);
        assert_eq!(decode(&mut chunks, &body, piece).expect("it is right").len(), 66560);
        assert!(chunks.is_complete());
    }
    let mut short = Chunks::new(signer(seed), false);
    decode(&mut short, &body[..body.len() - 1], 1000).expect("so far it is right");
    assert!(!short.is_complete());
    body[100] = b'b';
    let changed = decode(&mut Chunks::new(signer(seed), false), &body, 1000);
    assert_eq!(changed, Err(Code::SignatureDoesNotMatch));
}

#[test]
fn test_signed_trailers() {
    let seed = "106e2a8a18243abcf37539882f36619c00e2dfc72633413f02d3b74544bfeb8e";
    let signatures = [
        "b474d8862b1487a5145d686f57f013e54db672cee1c953b3010fb58501ef5aa2",
        "1c1344b170168f8e65b41376b44b20fe354e373826ccbbe2c1d40a8cae51e5c7",
        "2ca2aba2005185cf7159c6277faf83795951dd77a3a99e6e65d5c9f85863f992",
    ];
    let trailers = "x-amz-checksum-crc32c:sOO8/Q==\r\n\
        x-amz-trailer-signature:d81f82fc3505edab99d459891051a732e8730629a2e4a59689829ca17fe2e435\r\n";
    let mut chunks = Chunks::new(signer(seed), true);
    decode(&mut chunks, &signed_body(signatures, trailers), 999).expect("it is right");
    assert!(chunks.is_complete());
    assert_eq!(chunks.trailer("x-amz-checksum-crc32c"), Some("sOO8/Q=="));
    // Some clients send it like this
    let more_ends = signed_body(signatures, &trailers.replacen("\r", "\n\r", 1));
    decode(&mut Chunks::new(signer(seed), true), &more_ends, 999).expect("it is right too");
    let changed = signed_body(signatures, &trailers.replace("sOO8", "sOO9"));
    let result = decode(&mut Chunks::new(signer(seed), true), &changed, 999);
    assert_eq!(result, Err(Code::SignatureDoesNotMatch));
}

#[test]
fn test_unsigned_chunks() {
    let mut chunks = Chunks::new(None, true);
    let body = b"3\r\nabc\r\nA\r\n0123456789\r\n0\r\nX-Amz-Checksum-Crc32: AAAA \r\n\r\n";
    assert_eq!(decode(&mut chunks, body, 4).expect("it is right"), b"abc0123456789");
    assert_eq!(chunks.trailer("x-amz-checksum-crc32"), Some("AAAA"));
}

#[test]
fn test_wrong_bodies() {
    let long = "1".repeat(2000);
    for body in ["x\r\n", "-1\r\n", "1ffffffffffffffff\r\n", "2\r\nabc\r\n", "0\r\n\r\nmore\n", &long] {
        let result = decode(&mut Chunks::new(None, true), body.as_bytes(), 7);
        assert_eq!(result, Err(Code::IncompleteBody), "{body}");
    }
    let many = format!("0\r\n{}", "a:b\r\n".repeat(9));
    for (body, may_have_trailers) in [("0\r\na:b\r\n", false), ("0\r\nab\r\n", true), (&many, true)] {
        let result = decode(&mut Chunks::new(None, may_have_trailers), body.as_bytes(), 7);
        assert_eq!(result, Err(Code::MalformedTrailerError), "{body}");
    }
}
