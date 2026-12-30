use std::fmt;

/// What was done in a round.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Numbers {
    /// How many volumes were read to find out what is used in them.
    pub volumes_read: u64,
    /// How many volumes were deleted.
    pub volumes_freed: u64,
    /// The size of these.
    pub bytes_freed: u64,
    /// How many bytes of data were moved out of volumes with little use, or into groups.
    pub bytes_moved: u64,
    /// How many groups were made.
    pub groups_made: u64,
    /// How many groups were deleted.
    pub groups_freed: u64,
    /// How many copies of chunks were made because some were missing.
    pub copies_made: u64,
    /// How many volumes must stay although nobody knows what is in them, and other
    /// things that couldn't be done.
    pub problems: u64,
}

impl fmt::Display for Numbers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "read {} volumes, freed {} with {} bytes, moved {} bytes, made {} groups, freed {}, made {} copies, {} problems",
            self.volumes_read,
            self.volumes_freed,
            self.bytes_freed,
            self.bytes_moved,
            self.groups_made,
            self.groups_freed,
            self.copies_made,
            self.problems
        )
    }
}
