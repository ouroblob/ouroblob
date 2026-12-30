use crate::error::Error;
use crate::field::divide;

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
