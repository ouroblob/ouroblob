//! The field GF(2^8) with the polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11D). Adding is
//! XOR.

/// The polynomial without x^8.
const POLYNOMIAL: u8 = 0x1D;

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

#[cfg(test)]
#[path = "tests/field.rs"]
mod tests;
