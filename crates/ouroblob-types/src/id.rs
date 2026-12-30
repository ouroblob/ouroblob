use std::fmt;

macro_rules! id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(u64);

        impl $name {
            /// Makes the id with the given number.
            pub const fn new(id: u64) -> Self {
                Self(id)
            }

            /// Returns the number of the id.
            pub const fn get(self) -> u64 {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}

id! {
    /// Identifies a node.
    NodeId
}

id! {
    /// Identifies a shelf in the cluster. Never used again for another one.
    ShelfId
}

id! {
    /// Identifies a volume in its shelf. Never used again for another one.
    VolumeId
}
