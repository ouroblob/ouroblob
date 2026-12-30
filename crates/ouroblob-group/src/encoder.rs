use crate::error::Error;
use crate::mixer::Mixer;
use crate::scheme::Scheme;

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

#[cfg(test)]
#[path = "tests/encoder.rs"]
mod tests;
