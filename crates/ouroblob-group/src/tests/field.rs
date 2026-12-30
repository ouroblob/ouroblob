use super::*;

#[test]
fn test_products_are_those_of_the_polynomial() {
    assert_eq!(multiply(2, 0x80), 0x1D);
    assert_eq!(multiply(0x53, 1), 0x53);
    assert_eq!(multiply(0x53, 0), 0);
    assert_eq!(multiply(0xFF, 0xFF), 0xE2);
}

#[test]
fn test_dividing_undoes_a_product() {
    for a in 0..=255 {
        for b in 1..=255 {
            assert_eq!(divide(multiply(a, b), b), a);
        }
    }
}
