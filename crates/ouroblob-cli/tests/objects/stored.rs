use bytes::Bytes;
use ouroblob::objects::ByteRange;
use ouroblob::objects::Error;
use ouroblob::objects::ObjectReader;
use ouroblob::objects::OxiaClient;
use ouroblob::objects::ReaderOptions;
use ouroblob::objects::WriterOptions;

pub const CHUNK: usize = 8 << 20;
pub const BUCKET: &str = "bucket";
/// How much a writer gets at once.
const PIECE: usize = 1_000_003;

/// Returns some bytes that differ from place to place.
pub fn data(size: usize) -> Bytes {
    let word = |index: usize| (index as u64 ^ size as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes();
    let mut data: Vec<u8> = (0..size.div_ceil(8)).flat_map(word).collect();
    data.truncate(size);
    data.into()
}

/// Cuts data as a writer gets it.
pub fn pieces(mut data: Bytes) -> impl Iterator<Item = Bytes> {
    std::iter::from_fn(move || (!data.is_empty()).then(|| data.split_to(data.len().min(PIECE))))
}

/// Writes an object of this size, which has it as its name.
pub async fn write(client: &OxiaClient, size: usize) -> Result<(), Error> {
    let options = WriterOptions::default();
    let mut writer = client.object_writer(BUCKET, &size.to_string(), options).await?;
    for piece in pieces(data(size)) {
        writer.write(piece).await?;
    }
    let object = writer.close(format!("etag of {size}"), None).await?;
    assert_eq!((object.size, object.etag), (size as u64, format!("etag of {size}")));
    Ok(())
}

/// Reads all that the reader has.
pub async fn read_all<C, K>(mut reader: ObjectReader<C, K>) -> Result<Bytes, Error>
where
    C: ouroblob_catalog::Catalog + 'static,
    K: ouroblob_meta::Cluster + 'static,
{
    let mut data = Vec::new();
    while let Some(piece) = reader.read().await? {
        data.extend_from_slice(&piece);
    }
    Ok(data.into())
}

/// Reads an object of [`write`], and some ranges of it.
pub async fn check(client: &OxiaClient, size: usize) {
    let (name, expected) = (size.to_string(), data(size));
    let ranges = [
        0..size,
        0..1,
        size / 2..size / 2 + 5,
        CHUNK - 3..CHUNK + 3,
        CHUNK..CHUNK + 1,
        size.max(1) - 1..size,
    ];
    for range in ranges.into_iter().filter(|range| range.end <= size) {
        let bytes = ByteRange::Within(range.start as u64..range.end as u64);
        let options = ReaderOptions { range: (range.len() != size).then_some(bytes) };
        let reader = client.object_reader(BUCKET, &name, options).await.expect("it is there");
        assert_eq!(reader.object().size, size as u64);
        let found = read_all(reader).await.unwrap_or_else(|error| panic!("{size}, {range:?}: {error:?}"));
        assert!(found == expected[range.clone()], "{size}, {range:?}");
    }
}
