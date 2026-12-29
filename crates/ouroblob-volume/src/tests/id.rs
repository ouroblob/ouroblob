use super::*;

#[test]
fn test_volume_id_displays_its_number() {
    let id = VolumeId::new(42);
    assert_eq!(id.get(), 42);
    assert_eq!(id.to_string(), "42");
}
