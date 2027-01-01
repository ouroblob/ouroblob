use futures_util::stream;

use super::*;

fn yields(pieces: &[&'static str]) -> ValueStream {
    let size = pieces.iter().map(|piece| piece.len() as u64).sum();
    let pieces: Vec<_> = pieces.iter().map(|piece| Ok(Bytes::from_static(piece.as_bytes()))).collect();
    ValueStream::new(size, stream::iter(pieces))
}

#[compio::test]
async fn test_a_value_is_collected_if_it_is_not_too_long() {
    assert_eq!(yields(&[]).bytes().await.expect("it is short"), "");
    assert_eq!(yields(&["abc"]).bytes().await.expect("it is short"), "abc");
    assert_eq!(yields(&["ab", "c", "de"]).bytes_up_to(5).await.expect("it is short"), "abcde");
    assert!(matches!(yields(&["ab", "c"]).bytes_up_to(2).await, Err(Error::TooLarge { limit: 2 })));

    // What was taken already doesn't count
    let mut value = yields(&["ab", "c"]);
    assert_eq!(value.try_next().await.expect("it is there").expect("it is there"), "ab");
    assert_eq!(value.bytes_up_to(1).await.expect("it is short"), "c");
}

#[compio::test]
async fn test_everything_that_is_a_value_is_taken_as_one() {
    async fn read<How>(value: impl IntoValue<How>) -> Result<Vec<u8>, Box<dyn StdError + Send + Sync>> {
        match value.into_value().0 {
            Data::Whole(bytes) => Ok(bytes.to_vec()),
            Data::Stream(pieces) => {
                pieces.try_fold(Vec::new(), async |all, piece| Ok([all, piece.to_vec()].concat())).await
            }
        }
    }
    let bytes = Bytes::from_static(b"abc");
    let pieces = [bytes.slice(..1), bytes.slice(1..)];
    let results = pieces.clone().map(Ok::<_, std::io::Error>);
    assert_eq!(read("abc").await.expect("it can't fail"), b"abc");
    assert_eq!(read("abc".to_owned()).await.expect("it can't fail"), b"abc");
    assert_eq!(read(b"abc".to_vec()).await.expect("it can't fail"), b"abc");
    assert_eq!(read(bytes).await.expect("it can't fail"), b"abc");
    assert_eq!(read(stream::iter(pieces)).await.expect("it can't fail"), b"abc");
    assert_eq!(read(stream::iter(results)).await.expect("it can't fail"), b"abc");
    let cut_off = stream::iter([Err::<Bytes, _>(std::io::Error::other("cut off"))]);
    assert_eq!(read(cut_off).await.expect_err("it fails").to_string(), "cut off");
}

#[compio::test]
async fn test_a_value_that_ends_too_early_is_an_error() {
    let mut value = ValueStream::new(3, stream::iter([Ok(Bytes::from_static(b"ab"))]));
    assert_eq!(value.try_next().await.expect("it is there").expect("it is there"), "ab");
    assert!(matches!(value.try_next().await, Err(Error::Unavailable(_))));
    assert_eq!(value.try_next().await.expect("it was told once"), None);
}

#[test]
fn test_an_error_can_go_to_another_thread() {
    // What collects any errors, such as `anyhow`, asks for this
    let _: Box<dyn StdError + Send + Sync> = Box::new(Error::NotFound);
}
