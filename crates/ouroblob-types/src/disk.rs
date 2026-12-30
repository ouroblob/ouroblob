use std::fmt;

/// The kind of disk a shelf is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Disk {
    /// A solid state disk.
    Ssd,
    /// A hard disk.
    Hdd,
}

impl fmt::Display for Disk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ssd => "SSD",
            Self::Hdd => "HDD",
        })
    }
}
