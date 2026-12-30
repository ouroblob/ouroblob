/// What a volume has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VolumeKind {
    /// Chunks.
    Data,
    /// What restores other volumes of its group.
    Parity,
}
