//! Tells whether what clients were told about objects, keys, journals and changes can be true. Only tests may
//! depend on it.

mod check;
mod content;
mod event;
mod key;
mod workload;

pub use check::Wrong;
pub use check::check;
pub use content::Content;
pub use event::Answer;
pub use event::Condition;
pub use event::Event;
pub use event::Request;
pub use key::KeyAnswer;
pub use key::KeyCondition;
pub use key::KeyEvent;
pub use key::KeyRequest;
pub use key::Written;
pub use key::check_keys;
pub use workload::Round;
pub use workload::Target;
pub use workload::Workload;
