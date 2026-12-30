//! Files that are read and written past the page cache of the system. That needs
//! memory, positions and lengths at multiples of a page.

use std::io;

use compio::fs::File;
use compio::fs::OpenOptions;

use crate::directory::Directory;
use crate::error::Error;
use crate::format::PAGE;

/// Opens a file past the page cache, or through it if its file system can't do
/// without.
pub(crate) async fn open(dir: &Directory, name: &str, options: &OpenOptions) -> Result<File, Error> {
    match dir.open_file(name, &past_cache(options)).await {
        Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::InvalidInput => {
            dir.open_file(name, options).await
        }
        opened => opened,
    }
}

#[cfg(not(compio_sim))]
fn past_cache(options: &OpenOptions) -> OpenOptions {
    let mut options = options.clone();
    options.custom_flags(rustix::fs::OFlags::DIRECT.bits().cast_signed());
    options
}

/// A simulation has no page cache.
#[cfg(compio_sim)]
fn past_cache(options: &OpenOptions) -> OpenOptions {
    options.clone()
}

/// Returns a buffer for `len` bytes, with some that are not used before its first page.
/// What is written goes after them. It must not grow.
pub(crate) fn buffer(len: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(len + PAGE);
    buf.resize(start_of(&buf), 0);
    buf
}

/// Returns where the first page of a buffer starts.
pub(crate) fn start_of(buf: &[u8]) -> usize {
    let address = buf.as_ptr().addr();
    address.next_multiple_of(PAGE) - address
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/direct.rs"]
mod tests;
