use rusty_erasure::Coder;
use rusty_erasure::Matrix;

/// How much of each piece is computed at once, so that all of it stays in the cache of
/// the CPU.
const TILE: usize = 64 * 1024;
/// Stands for what comes after the end of a piece.
const ZEROS: &[u8] = &[0; TILE];

/// Adds up pieces, each multiplied by a factor, for several results at once.
#[derive(Debug)]
pub(crate) struct Mixer(Coder);

impl Mixer {
    /// Each result has a row with a factor for each piece.
    pub(crate) fn new(rows: &[Vec<u8>]) -> Self {
        let pieces = rows[0].len();
        // The coder wants a row for each piece, too
        let same = (0..pieces * pieces).map(|index| u8::from(index % (pieces + 1) == 0));
        let matrix = same.chain(rows.iter().flatten().copied()).collect();
        let matrix = Matrix::from_bytes(pieces + rows.len(), pieces, matrix).expect("all rows are as long");
        Self(rusty_erasure::coder(matrix).expect("there is a row"))
    }

    /// Returns the results, of `len` bytes each. Shorter pieces count as filled up with
    /// zeros. None may be longer.
    pub(crate) fn mix(&self, pieces: &[&[u8]], len: usize) -> Vec<Vec<u8>> {
        assert!(
            pieces.len() == self.0.k() && pieces.iter().all(|piece| piece.len() <= len),
            "checked before"
        );
        let mut results = vec![vec![0; len]; self.0.p()];
        for start in (0..len).step_by(TILE) {
            let end = len.min(start + TILE);
            let filled: Vec<_> = pieces.iter().map(|piece| fill(piece, start, end)).collect();
            let tiles: Vec<_> = pieces
                .iter()
                .zip(&filled)
                .map(|(piece, filled)| match filled {
                    Some(filled) => filled,
                    None => piece.get(start..end).unwrap_or(&ZEROS[..end - start]),
                })
                .collect();
            let mut outputs: Vec<_> = results.iter_mut().map(|result| &mut result[start..end]).collect();
            self.0.encode(&tiles, &mut outputs).expect("all tiles are as long");
        }
        results
    }
}

/// Returns a tile of its own if the piece ends in the middle of it.
fn fill(piece: &[u8], start: usize, end: usize) -> Option<Vec<u8>> {
    if piece.len() <= start || piece.len() >= end {
        return None;
    }
    let mut tile = piece[start..].to_vec();
    tile.resize(end - start, 0);
    Some(tile)
}
