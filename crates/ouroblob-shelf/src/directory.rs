use std::io;
use std::path::Path;

use compio::buf::BufResult;
use compio::fs::File;
use compio::fs::OpenOptions;
use compio::io::AsyncWriteAtExt;

#[cfg(not(compio_sim))]
use crate::blocking;
use crate::format::PAGE;

/// The names of the entries of `dir`.
///
/// compio can only list a directory under compio-sim.
pub(crate) async fn list(dir: &Path) -> io::Result<Vec<String>> {
    #[cfg(compio_sim)]
    let names = compio::fs::read_dir(dir).await?.map(|entry| entry.file_name()).collect::<Vec<_>>();
    #[cfg(not(compio_sim))]
    let names = {
        let dir = dir.to_path_buf();
        let read = move || {
            let entries = std::fs::read_dir(dir)?;
            entries.map(|entry| Ok(entry?.file_name())).collect::<io::Result<Vec<_>>>()
        };
        blocking::run(read).await?
    };
    Ok(names.into_iter().map(|name| name.to_string_lossy().into_owned()).collect())
}

/// Creates `dir` unless it exists. Its parent must exist.
pub(crate) async fn create(dir: &Path) -> io::Result<()> {
    match compio::fs::create_dir(dir).await {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

/// Removes a file, unless it is gone already.
pub(crate) async fn remove_file(path: &Path) -> io::Result<()> {
    match compio::fs::remove_file(path).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Makes the names in `dir` durable.
pub(crate) async fn sync(dir: &Path) -> io::Result<()> {
    let file = File::open(dir).await?;
    file.sync_all().await?;
    file.close().await
}

/// Creates a file with `content`, which is durable when this returns, unlike
/// its name.
pub(crate) async fn create_file(path: &Path, content: Vec<u8>) -> io::Result<File> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path).await?;
    let BufResult(result, _) = file.write_all_at(content, 0).await;
    result?;
    file.sync_all().await?;
    Ok(file)
}

/// Creates a small file, writes it to disk, and removes it again. Returns how the
/// first two went, and the last one.
///
/// So the disk has to work, and there must be room for one more file. It doesn't
/// matter if others do the same at once, or if a crash left the file.
pub(crate) async fn probe(path: &Path) -> [io::Result<()>; 2] {
    let written = write_probe(path).await;
    // Also after an error: the next one must need a new file again
    [written, remove_file(path).await]
}

async fn write_probe(path: &Path) -> io::Result<()> {
    let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(path).await?;
    // Some file systems keep less than this next to the name of the file
    file.write_all_at(vec![0; PAGE], 0).await.0?;
    file.sync_all().await?;
    file.close().await
}
