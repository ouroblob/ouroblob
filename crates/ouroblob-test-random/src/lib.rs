//! Random input for whatever reads what others have written. Only tests may depend on
//! it, as it also counts what they allocate.

mod memory;
mod random;
mod run;

pub use random::Random;
pub use run::run;
