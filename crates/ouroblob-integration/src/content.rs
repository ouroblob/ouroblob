use std::iter;
use std::ops::Range;

use bytes::Bytes;
use compio_sim::rand;
use compio_sim::rand::below;
use compio_sim::rand::chance;
use ouroblob::objects::ObjectReader;

const CHUNK: u64 = 8 << 20;

/// What an object has. It can be made again from its number, so nobody has to keep it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Content {
    /// The number that it is made from.
    pub seed: u64,
    /// The number of bytes.
    pub size: u64,
}

impl Content {
    /// Makes one of up to 64 KiB, but often of a few bytes.
    pub fn small() -> Self {
        Self { seed: rand::u64(), size: below(1 << below(17)) }
    }

    /// Makes one of up to `chunks` chunks, often with a size close to the end of one.
    pub fn large(chunks: u64) -> Self {
        let any = below(chunks * CHUNK);
        let size = if chance(0.5) { (any + 1).next_multiple_of(CHUNK) + below(5) - 2 } else { any };
        Self { seed: rand::u64(), size }
    }

    /// Returns some of its bytes.
    pub fn bytes(self, range: Range<u64>) -> Bytes {
        let words = range.start / 8..range.end.div_ceil(8);
        let skip = (range.start % 8) as usize;
        // Not byte by byte, as that takes more time than all else in some tests
        let mut bytes = vec![0; (words.end - words.start) as usize * 8];
        for (place, word) in bytes.as_chunks_mut().0.iter_mut().zip(words) {
            let word = (self.seed ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            *place = word.to_le_bytes();
        }
        bytes.truncate(skip + (range.end - range.start) as usize);
        Bytes::from(bytes).slice(skip..)
    }

    /// Cuts some of its bytes into pieces of random sizes.
    pub fn pieces(self, range: Range<u64>) -> impl Iterator<Item = Bytes> {
        let mut at = range.start;
        iter::from_fn(move || {
            let start = at;
            at = range.end.min(at + 1 + below(1 << below(25)));
            (start < range.end).then(|| self.bytes(start..at))
        })
    }

    /// Reads all that the reader has, and compares it with these bytes.
    ///
    /// # Errors
    ///
    /// When the reader fails.
    ///
    /// # Panics
    ///
    /// When it reads something else.
    pub async fn check<C, K>(
        self,
        mut reader: ObjectReader<C, K>,
        range: Range<u64>,
    ) -> Result<(), ouroblob::objects::Error>
    where
        C: ouroblob_catalog::Catalog + 'static,
        K: ouroblob_meta::Cluster + 'static,
    {
        assert_eq!(reader.object().size, self.size);
        let mut at = range.start;
        while let Some(piece) = reader.read().await? {
            let end = at + piece.len() as u64;
            assert!(end <= range.end, "it reads too much");
            assert!(piece == self.bytes(at..end), "it reads something else at {at}");
            at = end;
        }
        assert_eq!(at, range.end, "it reads too little");
        Ok(())
    }
}
