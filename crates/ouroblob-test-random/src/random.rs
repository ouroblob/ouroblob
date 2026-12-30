use std::ops::Range;

/// Makes random things, always the same from the same seed.
#[derive(Clone, Debug)]
pub struct Random(fastrand::Rng);

/// Numbers around which mistakes are likely.
const EDGES: [u64; 16] = [
    0,
    1,
    2,
    7,
    8,
    127,
    128,
    255,
    256,
    4095,
    4096,
    65_535,
    u32::MAX as u64,
    i64::MAX as u64,
    i64::MAX as u64 + 1,
    u64::MAX,
];

impl Random {
    /// Starts from a seed.
    pub fn new(seed: u64) -> Self {
        Self(fastrand::Rng::with_seed(seed))
    }

    /// Returns a number below `limit`.
    pub fn below(&mut self, limit: usize) -> usize {
        self.0.usize(..limit)
    }

    /// Tells whether something happens that does so once in `times`.
    pub fn once_in(&mut self, times: usize) -> bool {
        self.below(times) == 0
    }

    /// Returns one of these.
    pub fn one_of<'a, T: ?Sized>(&mut self, all: &[&'a T]) -> &'a T {
        all[self.below(all.len())]
    }

    /// Returns a number, often a small one or one at the edge of a type.
    pub fn number(&mut self) -> u64 {
        match self.below(4) {
            0 => EDGES[self.below(EDGES.len())],
            1 => EDGES[self.below(EDGES.len())].wrapping_sub(self.0.u64(..3)),
            2 => self.0.u64(..100),
            _ => self.0.u64(..) >> self.below(64),
        }
    }

    /// Returns a number of bytes in this range.
    pub fn bytes(&mut self, length: Range<usize>) -> Vec<u8> {
        let length = self.0.usize(length);
        (0..length).map(|_| self.0.u8(..)).collect()
    }

    /// Returns a text with up to `most` characters, of which some are special.
    pub fn text(&mut self, most: usize) -> String {
        const SPECIAL: [&str; 18] = [
            "/", ".", "..", ":", "%", "&", "<", ">", "\"", " ", "+", "=", ",", "\n", "\0", "ä", "𝄞",
            "\u{fffd}",
        ];
        let length = self.below(most + 1);
        (0..length)
            .map(|_| match self.below(8) {
                0 => self.one_of(&SPECIAL).to_owned(),
                1 => self.0.char(..).to_string(),
                _ => self.0.alphanumeric().to_string(),
            })
            .collect()
    }

    /// Changes something in the bytes, once or a few times.
    pub fn damage(&mut self, bytes: &mut Vec<u8>) {
        for _ in 0..1 + self.below(4) {
            let at = self.below(bytes.len() + 1);
            let size = self.below(12);
            let end = bytes.len().min(at + self.below(1 << size));
            match self.below(8) {
                0 => bytes.truncate(at),
                1 => drop(bytes.drain(at..end)),
                2 => {
                    let copy = bytes[at..end].to_vec();
                    let to = self.below(bytes.len() + 1);
                    bytes.splice(to..to, copy);
                }
                3 => {
                    let new = self.bytes(0..20);
                    bytes.splice(at..at, new);
                }
                4 => {
                    let width = [1, 2, 4, 8][self.below(4)];
                    let number = self.number().to_le_bytes();
                    let end = bytes.len().min(at + width);
                    bytes[at..end].copy_from_slice(&number[..end - at]);
                }
                _ if at < bytes.len() => bytes[at] ^= 1 << self.below(8),
                _ => bytes.push(self.0.u8(..)),
            }
        }
    }

    /// Changes something in a text, once or a few times. It may put one of `words` into it.
    pub fn damage_text(&mut self, text: &str, words: &[&str]) -> String {
        let mut bytes = text.as_bytes().to_vec();
        if !words.is_empty() && self.once_in(2) {
            let at = self.below(bytes.len() + 1);
            bytes.splice(at..at, self.one_of(words).bytes());
        }
        if self.once_in(2) {
            self.damage(&mut bytes);
        }
        String::from_utf8_lossy(&bytes).into_owned()
    }
}
