//! How parity is computed, and lost volumes from it.

use rusty_erasure::Coder;
use rusty_erasure::Matrix;

use crate::Error;

/// The most volumes that a group can have.
const MAX_VOLUMES: usize = 32;

/// How many volumes of a group have data, and how many have parity.
///
/// The volumes have numbers: first those with data, from 0 on, and then those with
/// parity. If any are gone, but not more than there are with parity, each of them can
/// be computed from the others.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Scheme {
    data: usize,
    parity: usize,
}

impl Scheme {
    /// Makes a scheme with at least one volume of each kind, and up to 32 together.
    ///
    /// # Errors
    ///
    /// When there are too few or too many volumes.
    pub fn new(data: usize, parity: usize) -> Result<Self, Error> {
        if data == 0 || parity == 0 {
            return Err(Error::invalid("a group needs volumes with data, and with parity"));
        }
        if data.saturating_add(parity) > MAX_VOLUMES {
            return Err(Error::invalid("a group can't have more than 32 volumes"));
        }
        Ok(Self { data, parity })
    }

    /// Returns the number of volumes with data.
    pub fn data(self) -> usize {
        self.data
    }

    /// Returns the number of volumes with parity.
    pub fn parity(self) -> usize {
        self.parity
    }

    /// Returns the number of all volumes.
    pub fn volumes(self) -> usize {
        self.data + self.parity
    }

    /// By what the bytes of each volume with data are multiplied, before they are added
    /// up to those of `volume`.
    ///
    /// **This is what stored parity means, so it must never change.** With k volumes with
    /// data, a volume with parity has the number v from k on. There, the factor of the
    /// data volume j is (k + j) / (v + j) in GF(2^8), where + is XOR of the numbers. That
    /// is a Cauchy matrix whose columns are scaled so that its first row has only ones:
    /// the first volume with parity is the XOR of the data.
    pub(crate) fn factors(self, volume: usize) -> Vec<u8> {
        let number = |index: usize| u8::try_from(index).expect("a group has at most 32 volumes");
        let (first_parity, volume) = (number(self.data), number(volume));
        let factor = |data| {
            if volume < first_parity {
                return u8::from(data == volume);
            }
            divide(first_parity ^ data, volume ^ data)
        };
        (0..first_parity).map(factor).collect()
    }
}

/// The polynomial without x^8.
const POLYNOMIAL: u8 = 0x1D;

/// Multiplies in the field GF(2^8) with the polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11D).
/// Adding is XOR.
pub(crate) fn multiply(mut a: u8, mut b: u8) -> u8 {
    let mut product = 0;
    while b != 0 {
        if b & 1 != 0 {
            product ^= a;
        }
        let overflows = a & 0x80 != 0;
        a <<= 1;
        if overflows {
            a ^= POLYNOMIAL;
        }
        b >>= 1;
    }
    product
}

/// Divides by `b`, which must not be zero.
pub(crate) fn divide(a: u8, b: u8) -> u8 {
    // b^255 is 1 for all but zero
    (0..254).fold(a, |quotient, _| multiply(quotient, b))
}

/// Computes the parity of a group.
#[derive(Debug)]
pub struct Encoder {
    scheme: Scheme,
    mixer: Mixer,
}

impl Encoder {
    /// Makes an encoder, which can be used for many groups.
    pub fn new(scheme: Scheme) -> Self {
        let rows: Vec<_> = (scheme.data()..scheme.volumes()).map(|volume| scheme.factors(volume)).collect();
        Self { scheme, mixer: Mixer::new(&rows) }
    }

    /// Returns a range of each volume with parity, from the same range of each one with
    /// data. A volume that ends before the end of the range counts as filled up with
    /// zeros. The results are as long as the longest piece.
    ///
    /// # Errors
    ///
    /// When the number of pieces isn't that of the volumes with data.
    pub fn encode(&self, data: &[&[u8]]) -> Result<Vec<Vec<u8>>, Error> {
        if data.len() != self.scheme.data() {
            return Err(Error::invalid("there must be a piece of each volume with data"));
        }
        let len = data.iter().map(|piece| piece.len()).max().unwrap_or_default();
        Ok(self.mixer.mix(data, len))
    }
}

/// Computes one volume of a group from others.
#[derive(Debug)]
pub struct Restorer {
    pieces: usize,
    mixer: Mixer,
}

impl Restorer {
    /// Makes one for the volume `lost`, which needs the volumes `others`: as many as there
    /// are with data, but it doesn't matter which. It can be used for all ranges, and for
    /// all groups where the same volumes are there.
    ///
    /// # Errors
    ///
    /// When there are too few or too many others, the same one is there twice, or a number
    /// is too high.
    pub fn new(scheme: Scheme, lost: usize, others: &[usize]) -> Result<Self, Error> {
        if others.len() != scheme.data() {
            return Err(Error::invalid("it takes as many other volumes as there are with data"));
        }
        if others.iter().chain([&lost]).any(|volume| *volume >= scheme.volumes()) {
            return Err(Error::invalid("the group has no such volume"));
        }
        if others.iter().enumerate().any(|(index, volume)| others[..index].contains(volume)) {
            return Err(Error::invalid("the same volume is there twice"));
        }
        // The others are products of the data and a matrix. Its inverse makes the data
        // of them, and with the factors of the lost volume that volume.
        let matrix = |rows: &[usize]| {
            let factors = rows.iter().flat_map(|volume| scheme.factors(*volume)).collect();
            Matrix::from_bytes(rows.len(), scheme.data(), factors).expect("all rows are as long")
        };
        let inverse = matrix(others).invert().expect("the rows of a Cauchy matrix are independent");
        let row = matrix(&[lost]).multiply(&inverse).expect("the sizes fit");
        Ok(Self { pieces: others.len(), mixer: Mixer::new(&[row.as_bytes().to_vec()]) })
    }

    /// Returns `len` bytes of the lost volume, from the same range of each of the others,
    /// in the order that they were given in. A shorter piece counts as filled up with
    /// zeros.
    ///
    /// # Errors
    ///
    /// When the number of pieces is wrong, or one is longer than the range.
    pub fn restore(&self, others: &[&[u8]], len: usize) -> Result<Vec<u8>, Error> {
        if others.len() != self.pieces {
            return Err(Error::invalid("there must be a piece of each of the other volumes"));
        }
        if others.iter().any(|piece| piece.len() > len) {
            return Err(Error::invalid("a piece is longer than the range"));
        }
        Ok(self.mixer.mix(others, len).swap_remove(0))
    }
}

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

#[cfg(test)]
#[path = "tests/parity.rs"]
mod tests;
