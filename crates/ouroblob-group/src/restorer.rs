use rusty_erasure::Matrix;

use crate::error::Error;
use crate::mixer::Mixer;
use crate::scheme::Scheme;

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

#[cfg(test)]
#[path = "tests/restorer.rs"]
mod tests;
